// csimock is a CSI driver that answers with canned values, served by grpc-go
// as a real driver is: csi.v1.Identity, csi.v1.Node and the kubelet's
// pluginregistration.Registration on one unix socket. It prints each request
// it gets as one JSON line on stdout ({"method", "request", "deadline_ms",
// "metadata"}), so a test can check what the client sent.
//
//	go run ./hack/csimock -sock /tmp/csi.sock
//
// Canned behaviour a client test relies on:
//   - GetPluginInfo's manifest holds a "big" entry of 200 KiB (flow control
//     on the client's receive side).
//   - NodeStageVolume of volume "missing" fails with NotFound and a message
//     with non-ASCII and percent characters (grpc-message percent-encoding).
//   - Each answer carries the header and trailer "x-mock: csimock", so the
//     trailers refer to the dynamic HPACK table filled by the headers.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
	reg "k8s.io/kubelet/pkg/apis/pluginregistration/v1"
)

const driver = "driver.longhorn.io"

var outMu sync.Mutex

// record prints one request as a JSON line and sets the canned header/trailer.
func record(ctx context.Context, method string, req proto.Message) {
	r, _ := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: false}.Marshal(req)
	line := map[string]any{"method": method, "request": json.RawMessage(r)}
	if d, ok := ctx.Deadline(); ok {
		line["deadline_ms"] = time.Until(d).Milliseconds()
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		m := map[string]string{}
		for k, v := range md {
			m[k] = strings.Join(v, ",")
		}
		line["metadata"] = m
	}
	b, _ := json.Marshal(line)
	outMu.Lock()
	fmt.Println(string(b))
	outMu.Unlock()
	grpc.SetHeader(ctx, metadata.Pairs("x-mock", "csimock"))
	grpc.SetTrailer(ctx, metadata.Pairs("x-mock", "csimock"))
}

type identity struct {
	csi.UnimplementedIdentityServer
}

func (identity) GetPluginInfo(ctx context.Context, r *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	record(ctx, "GetPluginInfo", r)
	return &csi.GetPluginInfoResponse{
		Name:          driver,
		VendorVersion: "v1.7.2",
		Manifest:      map[string]string{"url": "https://longhorn.io", "big": strings.Repeat("0123456789abcdef", 200*1024/16)},
	}, nil
}

func (identity) GetPluginCapabilities(ctx context.Context, r *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	record(ctx, "GetPluginCapabilities", r)
	return &csi.GetPluginCapabilitiesResponse{}, nil
}

func (identity) Probe(ctx context.Context, r *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	record(ctx, "Probe", r)
	return &csi.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}

type node struct{ csi.UnimplementedNodeServer }

func (node) NodeStageVolume(ctx context.Context, r *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	record(ctx, "NodeStageVolume", r)
	if r.VolumeId == "missing" {
		return nil, status.Error(codes.NotFound, "volume \"missing\" not found: 100% gone, ünïcode")
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (node) NodeUnstageVolume(ctx context.Context, r *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	record(ctx, "NodeUnstageVolume", r)
	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (node) NodePublishVolume(ctx context.Context, r *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	record(ctx, "NodePublishVolume", r)
	return &csi.NodePublishVolumeResponse{}, nil
}

func (node) NodeUnpublishVolume(ctx context.Context, r *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	record(ctx, "NodeUnpublishVolume", r)
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (node) NodeGetVolumeStats(ctx context.Context, r *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error) {
	record(ctx, "NodeGetVolumeStats", r)
	return &csi.NodeGetVolumeStatsResponse{Usage: []*csi.VolumeUsage{
		{Available: 700, Total: 1000, Used: 300, Unit: csi.VolumeUsage_BYTES},
		{Available: 90, Total: 100, Used: 10, Unit: csi.VolumeUsage_INODES},
	}}, nil
}

func (node) NodeExpandVolume(ctx context.Context, r *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	record(ctx, "NodeExpandVolume", r)
	return &csi.NodeExpandVolumeResponse{CapacityBytes: r.GetCapacityRange().GetRequiredBytes()}, nil
}

func (node) NodeGetCapabilities(ctx context.Context, r *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	record(ctx, "NodeGetCapabilities", r)
	var caps []*csi.NodeServiceCapability
	for _, t := range []csi.NodeServiceCapability_RPC_Type{
		csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		csi.NodeServiceCapability_RPC_GET_VOLUME_STATS,
		csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
	} {
		caps = append(caps, &csi.NodeServiceCapability{Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{Type: t}}})
	}
	return &csi.NodeGetCapabilitiesResponse{Capabilities: caps}, nil
}

func (node) NodeGetInfo(ctx context.Context, r *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	record(ctx, "NodeGetInfo", r)
	return &csi.NodeGetInfoResponse{
		NodeId:             "node-1",
		MaxVolumesPerNode:  42,
		AccessibleTopology: &csi.Topology{Segments: map[string]string{"topology.kubernetes.io/zone": "z1", "kubernetes.io/hostname": "node-1"}},
	}, nil
}

type registration struct {
	reg.UnimplementedRegistrationServer
}

func (registration) GetInfo(ctx context.Context, r *reg.InfoRequest) (*reg.PluginInfo, error) {
	record(ctx, "GetInfo", r)
	return &reg.PluginInfo{
		Type:              reg.CSIPlugin,
		Name:              driver,
		Endpoint:          "/var/lib/kubelet/plugins/" + driver + "/csi.sock",
		SupportedVersions: []string{"1.0.0"},
	}, nil
}

func (registration) NotifyRegistrationStatus(ctx context.Context, r *reg.RegistrationStatus) (*reg.RegistrationStatusResponse, error) {
	record(ctx, "NotifyRegistrationStatus", r)
	return &reg.RegistrationStatusResponse{}, nil
}

func main() {
	sock := flag.String("sock", "/tmp/csimock.sock", "unix socket to serve on")
	flag.Parse()
	os.Remove(*sock)
	l, err := net.Listen("unix", *sock)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	s := grpc.NewServer()
	csi.RegisterIdentityServer(s, identity{})
	csi.RegisterNodeServer(s, node{})
	reg.RegisterRegistrationServer(s, registration{})
	fmt.Fprintln(os.Stderr, "csimock: serving on", *sock)
	if err := s.Serve(l); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
