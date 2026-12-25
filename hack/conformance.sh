#!/usr/bin/env bash
# The Kubernetes conformance suite (the e2e tests that certify a distribution)
# against the cluster of hack/cluster.sh, from the official conformance image.
# Results (JUnit and the log) in .kib/conformance/. Fails if a test does.
#
#   hack/conformance.sh                 every [Conformance] test: in parallel, then the [Serial] ones
#   FOCUS='Pods should get a host IP' hack/conformance.sh    only those matching FOCUS
#   SUITE=extended hack/conformance.sh  the e2e tests beyond conformance, of the SIGs in SIGS
#                                       (api-machinery|auth|cli|apps), feature-gated, alpha, beta,
#                                       disruptive, flaky and slow ones left out; in .kib/extended/
#
# Settings: PROCS (parallel ginkgo processes, 4), VERSION (that of hack/conformance-version, from
# which kib takes the version it says: src/k8s.rs), TIMEOUT (6h).
set -uo pipefail
cd "$(dirname "$0")/.."
VERSION=${VERSION:-$(cat hack/conformance-version)}; PROCS=${PROCS:-4}; TIMEOUT=${TIMEOUT:-6h}
OUT=$PWD/.kib/conformance
[ "${SUITE:-}" = extended ] && OUT=$PWD/.kib/extended
SKIP='\[Conformance\]|\[Feature:|\[Feature\]|FeatureGate:|\[Alpha\]|\[Beta\]|\[Disruptive\]|\[Flaky\]|\[Slow\]|\[NodeFeature|\[sig-windows\]'
mkdir -p "$OUT"
run() { # name, ginkgo arguments...
  local name=$1; shift
  # The image's own entrypoint expects to run in a pod of the cluster: ginkgo is called directly.
  # Each run its own report directory: the e2e binary names its JUnit file junit_01.xml.
  rm -rf "$OUT/$name" && mkdir -p "$OUT/$name"
  docker run --rm --user "$(id -u):$(id -g)" --network kib -e KUBECONFIG=/kubeconfig -v "$PWD/.kib/kubeconfig:/kubeconfig:ro" -v "$OUT/$name:/results" \
    --entrypoint /usr/local/bin/ginkgo "registry.k8s.io/conformance:$VERSION" --no-color --keep-going --timeout="$TIMEOUT" --junit-report="/results/$name.xml" --output-dir=/results "$@" \
    /usr/local/bin/e2e.test -- --kubeconfig=/kubeconfig --provider=skeleton --report-dir=/results --disable-log-dump 2>&1 | tee "$OUT/$name.log"
}
if [ "${SUITE:-}" = extended ]; then
  SIGS=${SIGS:-api-machinery|auth|cli|apps}
  run parallel --procs="$PROCS" --focus="\[sig-($SIGS)\]" --skip="$SKIP|\[Serial\]"
  run serial --procs=1 --focus="\[sig-($SIGS)\].*\[Serial\]" --skip="$SKIP"
elif [ -n "${FOCUS:-}" ]; then
  run focus --procs=1 --focus="$FOCUS"
else
  run parallel --procs="$PROCS" --focus='\[Conformance\]' --skip='\[Serial\]'
  run serial --procs=1 --focus='\[Serial\].*\[Conformance\]|\[Conformance\].*\[Serial\]'
fi
# The tally, from the JUnit reports.
python3 - "$OUT" <<'PY'
import glob, sys, xml.etree.ElementTree as ET
passed = failed = skipped = 0
fails = []
for f in glob.glob(sys.argv[1] + "/*/junit_01.xml"):
    for tc in ET.parse(f).getroot().iter("testcase"):
        # Ginkgo's own setup and teardown nodes are not tests.
        if (tc.get("name") or "").startswith(("[SynchronizedBeforeSuite]", "[SynchronizedAfterSuite]", "[ReportBeforeSuite]", "[ReportAfterSuite]", "[BeforeSuite]", "[AfterSuite]")):
            continue
        if tc.find("skipped") is not None:
            skipped += 1
        elif tc.find("failure") is not None or tc.find("error") is not None:
            failed += 1
            fails.append(tc.get("name"))
        else:
            passed += 1
print(f"passed {passed}, failed {failed}, skipped {skipped}")
with open(sys.argv[1] + "/failed.txt", "w") as out:
    out.write("\n".join(sorted(fails)) + "\n")
for name in sorted(fails):
    print("FAILED", name)
sys.exit(1 if failed or not passed else 0)
PY
