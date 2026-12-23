FROM debian:13
RUN apt-get -qq update && apt-get -qq install -y systemd systemd-sysv dbus sudo curl ca-certificates procps > /dev/null \
 && systemctl mask systemd-binfmt.service proc-sys-fs-binfmt_misc.automount systemd-udevd.service getty.target console-getty.service \
 && curl -fsSLo /usr/local/bin/kubectl https://dl.k8s.io/release/v1.37.3/bin/linux/amd64/kubectl && chmod +x /usr/local/bin/kubectl
CMD ["/sbin/init"]
