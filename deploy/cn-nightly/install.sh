#!/usr/bin/env bash
set -euo pipefail
umask 077
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
state="$root/var/cn-nightly"
java=${JAVA_HOME:-$HOME/.local/opt/jdk-24}
units=${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user
cd -- "$root"
test -x "$java/bin/java"
test -r config/cn-nightly-local.yml
mkdir -p -- "$state/packages" "$units"
exec 9>"$state/run.lock"
flock -n 9
./gradlew --console=plain --max-workers=2 :markets:cn:data-app:distZip :markets:cn:main-strategy-runtime:distZip
runtime=$(mktemp -d -- "$state/packages/runtime-XXXXXXXX")
for module in data-app main-strategy-runtime; do
    archive=(build/modules/markets/cn/"$module"/_output/distributions/*.zip)
    test "${#archive[@]}" -eq 1
    unzip -q -- "${archive[0]}" -d "$runtime"
done
for launcher in cn-data main-strategy; do
    extracted=("$runtime/$launcher-"*)
    test "${#extracted[@]}" -eq 1
    mv -- "${extracted[0]}" "$runtime/$launcher"
    test -x "$runtime/$launcher/bin/$launcher"
done
ln -s -- "$runtime" "$runtime/current"
mv -Tf -- "$runtime/current" "$state/runtime"
flock -u 9

JAVA_HOME="$java" /usr/bin/python3 deploy/cn-nightly/run.py --check
/usr/bin/python3 - "$root" "$java" "$units" <<'PY'
from pathlib import Path
import sys

root, java, units = sys.argv[1:]
deploy = Path(root) / "deploy/cn-nightly"
service = (deploy / "questdb-cn-nightly.service.in").read_text()
def escape(value):
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%")

(Path(units) / "questdb-cn-nightly.service").write_text(
    service.replace("@ROOT@", escape(root)).replace("@JAVA@", escape(java))
)
(Path(units) / "questdb-cn-nightly.timer").write_text((deploy / "questdb-cn-nightly.timer").read_text())
PY
systemd-analyze --user verify "$units/questdb-cn-nightly.service" "$units/questdb-cn-nightly.timer"
systemctl --user daemon-reload
systemctl --user enable --now questdb-cn-nightly.timer
systemctl --user list-timers questdb-cn-nightly.timer --no-pager
