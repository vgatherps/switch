#!/bin/sh
# Tests of hft-host.sh and run-binance.sh against a fake /proc, /sys, /etc, /lib, /dev tree (HFT_ROOT)
# with stub commands; no root, no network. The build step runs with stubs that report it done.
# Usage: sh deploy/test-hft-host.sh
# shellcheck disable=SC2016 # stub bodies expand when the stub runs
set -u
here=$(cd "$(dirname "$0")" && pwd)
script=$here/hft-host.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fails=0
check() { # description, command...
    desc=$1
    shift
    if "$@"; then
        echo "ok: $desc"
    else
        echo "FAIL: $desc"
        [ ! -f "$tmp/out" ] || cat "$tmp/out"
        fails=$((fails + 1))
    fi
}

root=$tmp/root
calls=$tmp/calls
stubs=$tmp/bin
printf '%s\n' '[Match]' 'MACAddress=0a:00:00:00:00:06' '' '[Link]' 'Unmanaged=yes' >"$tmp/unmanaged.network"
printf '%s\n' '[Network]' 'ManageForeignRoutingPolicyRules=no' >"$tmp/networkd-policy.conf"
mkdir -p "$stubs"
stub() { # name body
    printf '#!/bin/sh\necho "%s $*" >>"%s"\n%s\n' "$1" "$calls" "$2" >"$stubs/$1"
    chmod +x "$stubs/$1"
}
for c in pip3 curl rustup cargo install networkctl make taskset; do stub "$c" ""; done
stub chronyc "cat '$root/sources'"
# chronyc sources as AWS documents it, the PHC selected (`#*`).
printf '%s\n' 'MS Name/IP address         Stratum Poll Reach LastRx Last sample' \
    '===============================================================================' \
    '#* PHC0                          0   0   377     0   +184ns[ +198ns] +/- 5032ns' \
    '^- 169.254.169.123               1   4   377     8    -18us[  -18us] +/-  115us' >"$tmp/sources-phc"
# dmesg reads the fake kernel log; a missing file is an unreadable dmesg.
stub dmesg "cat '$root/kmsg'"
stub dnf 'case "$*" in *kernel-devel*) exit 1 ;; esac'
stub uname 'case "$1" in -r) echo "${FAKE_KERNEL:-6.1.0-test}" ;; *) echo "${FAKE_ARCH:-aarch64}" ;; esac'
stub pkg-config 'echo 25.11.3'
stub ip "[ \"\$*\" = '-4 route show default' ] && cat '$tmp/routes'; exit 0"
stub grubby "case \"\$1\" in --info=*) echo \"args=\\\"\$(cat '$tmp/grubby')\\\"\" ;; --update-kernel=*) echo \"\${2#--args=}\" >>'$tmp/grubby' ;; esac"
stub systemctl "case \"\$1\" in
    is-enabled) [ -e '$tmp/enabled' ] ;;
    is-active) [ \"\${FAKE_CHRONYD_INACTIVE:-}\" != 1 ] ;;
    enable) touch '$tmp/enabled' ;;
    reboot) cmp -s '$tmp/unmanaged.network' '$root/etc/systemd/network/00-switch-data.network' && touch '$tmp/unmanaged-before-reboot'
        cmp -s '$tmp/networkd-policy.conf' '$root/etc/systemd/networkd.conf.d/90-switch-kernel-receiver.conf' && touch '$tmp/policy-before-reboot'
        true ;;
    restart) [ \"\${FAKE_NETWORKD_FAIL:-}\" != 1 ] || exit 1
        if [ \"\$2\" = systemd-networkd.service ]; then
            cmp -s '$tmp/unmanaged.network' '$root/etc/systemd/network/00-switch-data.network' &&
            cmp -s '$tmp/networkd-policy.conf' '$root/etc/systemd/networkd.conf.d/90-switch-kernel-receiver.conf' &&
                touch '$tmp/policy-before-restart'
        fi ;;
esac"
stub pgrep "[ -e '$tmp/irqbalance' ]"
stub mountpoint '[ "$1" = -q ] && shift; [ -e "$1/.mounted" ]'
stub modinfo "case \"\$*\" in
    '-F srcversion vfio_pci_core') printf '%s\\n' \"\${FAKE_SRCVERSION-PATCHED}\" ;;
    '-n vfio_pci_core') [ \"\${FAKE_MODINFO_LOOKUP_FAIL:-no}\" = no ] || exit 1
        echo '$root/lib/modules/'\"\$(uname -r)\"'/kernel/drivers/vfio/pci/vfio-pci-core.ko.zst' ;;
esac"
stub rpm 'case "$1" in
    -qf) [ "${FAKE_RPM_ID:-}" != MISSING ] || exit 1
        case "$3" in
            "%{FILEDIGESTALGO}"*) echo "${FAKE_RPM_ALGO:-8}" ;;
            "[%{FILENAMES}"*) printf "%s %s\n" "$4" "${FAKE_RPM_DIGEST:-}" ;;
            *) printf "%s\n" "${FAKE_RPM_ID:-kernel6.18 Amazon Linux $(uname -r)}" ;;
        esac ;;
    *) exit 1 ;;
esac'
# switch-netconf: discover writes pretty JSON with rx_timestamps false (as the real one does); check
# prints the field as the real one does, or fails without the file; bind moves the data device to
# vfio-pci.
stub switch-netconf "case \"\$1\" in
    discover) printf '{\\n  \"version\": 1,\\n  \"rx_timestamps\": false,\\n  \"descriptors\": 1024\\n}\\n' >\"\$6\" ;;
    check) [ -f \"\$2\" ] && sed -n 's/^  \"rx_timestamps\": \\(.*\\),\$/rx_timestamps: \\1/p' \"\$2\" || exit 1
        # The real summary has more lines after rx_timestamps; a long one fails its writes
        # once a reader that stopped early (grep -q) has closed the pipe.
        [ -z \"\${FAKE_CHECK_LONG:-}\" ] || yes '  summary line' | head -n 100000 ;;
    bind) ln -sfn ../../drivers/vfio-pci '$root/sys/bus/pci/devices/0000:00:06.0/driver' ;;
esac"
stub switch-nic "echo 'switch-nic: hugepages: hugepages-2048kB used=23 free=489'"
export PATH="$stubs:$PATH"

nic() { # name pci mac driver
    d=$root/sys/bus/pci/devices/$2
    mkdir -p "$d" "$root/sys/bus/pci/drivers/$4" "$root/sys/class/net/$1"
    ln -sfn "../../drivers/$4" "$d/driver"
    ln -sfn "../../../bus/pci/devices/$2" "$root/sys/class/net/$1/device"
    echo "$3" >"$root/sys/class/net/$1/address"
    echo 0 >"$d/numa_node"
}

patch_file=$here/../conduit/docker/dpdk-ena-read-clock.patch
dpdk_stamp="dpdk-25.11.3 3719acc586b310c4f60ba230683bf4f1e12c6f2f5bee11f7c01b1bbd0ded7490 patch $(sha256sum "$patch_file" | cut -d' ' -f1)"

# A fresh c7g-like host: CPUs 0-7 on node 0, no SMT, management ens5, data ens6, stock modules.
host() {
    unset FAKE_ARCH FAKE_KERNEL FAKE_SRCVERSION FAKE_RPM_ID FAKE_RPM_ALGO FAKE_RPM_DIGEST FAKE_MODINFO_LOOKUP_FAIL
    rm -rf "$root" "$calls" "$tmp/enabled" "$tmp/irqbalance" "$tmp/unmanaged-before-reboot" \
        "$tmp/policy-before-reboot" "$tmp/policy-before-restart"
    mkdir -p "$root/proc" "$root/run" "$root/etc" "$root/dev/hugepages" "$root/sys/kernel/iommu_groups" \
        "$root/sys/devices/system/node/node0/hugepages/hugepages-2048kB" "$root/sys/module/vfio_pci_core" \
        "$root/sys/devices/system/clocksource/clocksource0" "$root/lib/modules/6.1.0-test/kernel/drivers/vfio/pci" \
        "$root/sys/devices/system/cpu"
    echo "ro console=ttyS0" >"$root/proc/cmdline"
    echo "ro console=ttyS0" >"$tmp/grubby"
    echo 0-7 >"$root/sys/devices/system/cpu/online"
    echo 0-7 >"$root/sys/devices/system/node/node0/cpulist"
    for c in 0 1 2 3 4 5 6 7; do
        mkdir -p "$root/sys/devices/system/cpu/cpu$c/topology"
        echo "$c" >"$root/sys/devices/system/cpu/cpu$c/topology/thread_siblings_list"
    done
    echo 0 >"$root/sys/devices/system/node/node0/hugepages/hugepages-2048kB/nr_hugepages"
    echo STOCK >"$root/sys/module/vfio_pci_core/srcversion"
    echo arch_sys_counter >"$root/sys/devices/system/clocksource/clocksource0/current_clocksource"
    printf '%s\n' '[    0.000000] clocksource: Switched to clocksource kvm-clock' \
        '[    1.200000] clocksource: Switched to clocksource tsc-early' \
        '[    2.400000] clocksource: Switched to clocksource tsc' >"$root/kmsg"
    : >"$root/dev/hugepages/.mounted"
    # AL2023's chrony.conf: the Time Sync NTP server (abridged).
    printf '%s\n' 'server 169.254.169.123 prefer iburst minpoll 4 maxpoll 4' 'driftfile /var/lib/chrony/drift' \
        >"$root/etc/chrony.conf"
    cp "$tmp/sources-phc" "$root/sources"
    # /opt/dpdk as this script builds it: 25.11.3 with the ENA read_clock patch.
    mkdir -p "$root/opt/dpdk/share"
    echo "$dpdk_stamp" >"$root/opt/dpdk/share/switch-dpdk.stamp"
    for irq in 10 11 12; do
        mkdir -p "$root/proc/irq/$irq"
        echo 0-7 >"$root/proc/irq/$irq/smp_affinity_list"
        echo 7 >"$root/proc/irq/$irq/effective_affinity_list"
    done
    nic ens5 0000:00:05.0 0a:00:00:00:00:05 ena
    nic ens6 0000:00:06.0 0a:00:00:00:00:06 ena
    printf '%s\n' 'default via 10.0.0.1 dev ens6 proto dhcp src 10.0.0.20 metric 513' \
        'default via 10.0.0.1 dev ens5 proto dhcp src 10.0.0.10 metric 512' >"$tmp/routes"
}
want_args="isolcpus=managed_irq,domain,6,7 nohz_full=6,7 rcu_nocbs=6,7 irqaffinity=0,1,2,3,4,5 transparent_hugepage=madvise hugepagesz=2M hugepages=0:512 ena.phc_enable=1"
# What the reboot changes: the kernel command line, the modules, and what the kernel then reports.
reboot() {
    echo "ro console=ttyS0 $want_args" >"$root/proc/cmdline"
    # ena.phc_enable=1 makes the ENA PHC appear as /dev/ptp_ena.
    : >"$root/dev/ptp_ena"
    echo "${FAKE_SRCVERSION-PATCHED}" >"$root/sys/module/vfio_pci_core/srcversion"
    echo 512 >"$root/sys/devices/system/node/node0/hugepages/hugepages-2048kB/nr_hugepages"
    echo 6,7 >"$root/sys/devices/system/cpu/isolated"
    echo 6,7 >"$root/sys/devices/system/cpu/nohz_full"
    : >"$root/lib/modules/6.1.0-test/kernel/drivers/vfio/pci/vfio-pci-core.ko.xz_no_wc"
    # irqaffinity= puts the IRQs on the housekeeping CPUs at boot.
    for irq in 10 11 12; do echo 0-5 >"$root/proc/irq/$irq/effective_affinity_list"; done
    # Model networkd's next boot: without the MAC-matched unmanaged file, data DHCP wins.
    if cmp -s "$tmp/unmanaged.network" "$root/etc/systemd/network/00-switch-data.network"; then
        echo 'default via 10.0.0.1 dev ens5 proto dhcp metric 512' >"$tmp/routes"
    else
        echo 'default via 10.0.0.1 dev ens6 proto dhcp metric 100' >"$tmp/routes"
    fi
}
run() { # mode [args]
    HFT_ROOT=$root sh "$script" "$@" >"$tmp/out" 2>&1
    echo $? >"$tmp/status"
}
status_is() { [ "$(cat "$tmp/status")" = "$1" ]; }
has() { grep -q "^$1: $2" "$tmp/out"; }
called() { grep -q -- "$1" "$calls" 2>/dev/null; }
env_has() { grep -qx "$1" "$root/etc/switch/host.env"; }

# vfio-pci is already patched on the fake host so apply does not build it (that path downloads
# amzn-drivers); the reboot then only applies the command line.
fresh_apply() {
    host
    : >"$root/lib/modules/6.1.0-test/kernel/drivers/vfio/pci/vfio-pci-core.ko.xz_no_wc"
    echo PATCHED >"$root/sys/module/vfio_pci_core/srcversion"
    run apply
}

host
run apply --kernel-receiver
check "kernel receiver apply reboots for CPU settings" status_is 100
check "kernel receiver persists Linux ENA mode" env_has DATA_DRIVER=ena
check "kernel receiver installs policy drop-in before reboot" test -e "$tmp/policy-before-reboot"
check "kernel receiver apply never binds or restarts networkd before reboot" sh -c "! grep -q 'switch-netconf bind\\|switch-netconf unbind\\|^systemctl restart systemd-networkd.service' '$calls'"
reboot
run boot
check "kernel receiver boot succeeds" status_is 0
check "kernel receiver boot keeps data ENI on ena" test "$(basename "$(readlink "$root/sys/bus/pci/devices/0000:00:06.0/driver")")" = ena
check "kernel receiver boot leaves NIC binding alone" sh -c "! grep -q 'switch-netconf bind\\|switch-netconf unbind' '$calls'"
check "kernel receiver boot moves IRQs to housekeeping" grep -qx "0,1,2,3,4,5" "$root/proc/irq/10/smp_affinity_list"
run verify
check "kernel receiver verifies on ena without VFIO" status_is 0
rm "$root/etc/systemd/networkd.conf.d/90-switch-kernel-receiver.conf"
: >"$calls"
run apply --kernel-receiver
check "kernel receiver no-reboot apply succeeds and restarts networkd" sh -c "[ \$(cat '$tmp/status') = 0 ] && [ -e '$tmp/policy-before-restart' ] && grep -q 'systemctl restart systemd-networkd.service' '$calls'"
: >"$calls"
(FAKE_NETWORKD_FAIL=1 run apply --kernel-receiver)
check "networkd restart failure stops kernel receiver setup without binding" sh -c "[ \$(cat '$tmp/status') = 1 ] && ! grep -q 'flush\\|switch-netconf bind\\|switch-netconf unbind' '$calls'"
ln -sfn ../../drivers/vfio-pci "$root/sys/bus/pci/devices/0000:00:06.0/driver"
run verify
check "kernel receiver verify rejects a non-ena data driver" status_is 1

fresh_apply
check "first apply reboots (exit 100) for the command line" status_is 100
check "the reboot is requested" called "systemctl reboot"
check "DPDK setup does not install kernel receiver policy or restart networkd" sh -c "[ ! -e '$root/etc/systemd/networkd.conf.d/90-switch-kernel-receiver.conf' ] && ! grep -q '^systemctl restart systemd-networkd.service' '$calls'"
check "the exact MAC-matched unmanaged config exists and reloads networkd before reboot" sh -c "[ -e '$tmp/unmanaged-before-reboot' ] && grep -q 'networkctl reload' '$calls'"
check "grubby gets every argument" grep -qx "$want_args" "$tmp/grubby"
check "management and data interfaces and CPUs are saved in host.env" sh -c "grep -qx MGMT_IF=ens5 '$root/etc/switch/host.env' && grep -qx DATA_IF=ens6 '$root/etc/switch/host.env' && grep -qx DATA_PCI=0000:00:06.0 '$root/etc/switch/host.env' && grep -qx APP_CPU=7 '$root/etc/switch/host.env' && grep -qx JUNCTION_CPU=6 '$root/etc/switch/host.env' && grep -qx ISOLATED=6,7 '$root/etc/switch/host.env' && grep -qx HOUSEKEEPING=0,1,2,3,4,5 '$root/etc/switch/host.env'"
check "deployment builds and installs switch-junctiond" sh -c "grep -q 'cargo build -q --release --locked -p switch-nic -p switch-netconf -p switch-junctiond' '$calls' && grep -q 'target/release/switch-junctiond /usr/local/bin/' '$calls'"
check "config is discovered via switch-netconf --aws with rx_timestamps false" sh -c "grep -q 'switch-netconf discover --interface ens6 --aws -o $root/etc/switch/dut.json' '$calls' && grep -qx '  \"rx_timestamps\": false,' '$root/etc/switch/dut.json'"
check "boot unit is installed and enabled without flushing or binding pre-reboot" sh -c "grep -q 'ExecStart=/usr/local/sbin/switch-hft-host boot' '$root/etc/systemd/system/switch-host.service' && [ -e '$tmp/enabled' ] && ! grep -q 'flush\\|switch-netconf bind' '$calls'"
check "apply enables chronyd without touching chrony.conf pre-reboot" sh -c "grep -q 'systemctl enable -q chronyd.service' '$calls' && ! grep -q '^refclock' '$root/etc/chrony.conf' && ! grep -q '^systemctl restart chronyd' '$calls'"

reboot
run boot
check "boot (switch-host.service) succeeds" status_is 0
check "boot flushes data ENI only and binds with --noiommu" sh -c "grep -qx 'MACAddress=0a:00:00:00:00:06' '$root/etc/systemd/network/00-switch-data.network' && grep -q 'ip addr flush dev ens6' '$calls' && ! grep -q 'dev ens5' '$calls' && grep -q 'switch-netconf bind $root/etc/switch/dut.json --noiommu' '$calls'"
check "boot moves IRQs to housekeeping and disables irqbalance" sh -c "grep -qx '0,1,2,3,4,5' '$root/proc/irq/10/smp_affinity_list' && grep -q 'systemctl disable --now -q irqbalance.service' '$calls'"
check "boot with /dev/ptp_ena configures PHC refclock and restarts chronyd" sh -c "[ \"\$(tail -n 1 '$root/etc/chrony.conf')\" = 'refclock PHC /dev/ptp_ena poll 0 delay 0.000010 prefer' ] && grep -q 'systemctl restart chronyd.service' '$calls'"
: >"$calls"
run boot
check "second boot is idempotent on chrony.conf" sh -c "[ \$(grep -c '^refclock PHC' '$root/etc/chrony.conf') = 1 ] && ! grep -q '^systemctl restart chronyd' '$calls'"
# Without /dev/ptp_ena, boot removes only our PHC refclock line and preserves unrelated ones.
mv "$root/dev/ptp_ena" "$tmp/ptp_ena"
sed -i.bak '/^refclock PHC/d' "$root/etc/chrony.conf"
cp "$root/etc/chrony.conf" "$tmp/chrony.conf"
printf '%s\n' 'refclock PHC /dev/ptp0 poll 2' >>"$root/etc/chrony.conf"
cp "$root/etc/chrony.conf" "$tmp/chrony-other.conf"
printf '%s\n' 'refclock PHC /dev/ptp_ena poll 0 delay 0.000010 prefer' >>"$root/etc/chrony.conf"
: >"$calls"
run boot
check "boot without /dev/ptp_ena removes only the ENA PHC line and restarts chronyd" sh -c "cmp -s '$tmp/chrony-other.conf' '$root/etc/chrony.conf' && [ \$(grep -c '^systemctl restart chronyd.service' '$calls') = 1 ]"
cp "$tmp/chrony.conf" "$root/etc/chrony.conf"
mv "$tmp/ptp_ena" "$root/dev/ptp_ena"
HFT_ROOT=$root sh "$script" boot >/dev/null 2>&1

: >"$calls"
run apply
check "apply after reboot is idempotent (no reboot, grubby, or discover)" sh -c "[ \$(cat '$tmp/status') = 0 ] && ! grep -q '^grubby --update\\|discover\\|^systemctl reboot' '$calls'"
cp "$root/etc/switch/host.env" "$tmp/host.env"
: >"$calls"
run apply --kernel-receiver
check "kernel receiver apply refuses vfio-bound data ENI without mutating state" sh -c "[ \$(cat '$tmp/status') = 1 ] && cmp -s '$tmp/host.env' '$root/etc/switch/host.env' && ! grep -q '^switch-netconf\\|^networkctl\\|^systemctl\\|^grubby' '$calls'"

rm "$root/etc/systemd/network/00-switch-data.network"
: >"$calls"
run apply
check "no-reboot reapply restores missing unmanaged config and reloads networkd" sh -c "[ \$(cat '$tmp/status') = 0 ] && cmp -s '$tmp/unmanaged.network' '$root/etc/systemd/network/00-switch-data.network' && grep -q 'networkctl reload' '$calls' && ! grep -q '^systemctl reboot' '$calls'"

run verify
check "a finished host verifies clean" status_is 0
for step in cmdline management data cpus hugepages pools irqbalance irqs vfio_wc clocksource unit config chrony; do
    check "verify reports $step ok" has "$step" ok
done
sed 's/^#\* PHC0/#- PHC0/; s/^\^- 169/^* 169/' "$tmp/sources-phc" >"$root/sources"
run verify
check "verify fails when PHC exists but is not selected" status_is 1
(FAKE_CHRONYD_INACTIVE=1 run verify)
check "verify fails when chronyd is not running" status_is 1
mv "$root/dev/ptp_ena" "$tmp/ptp_ena"
run verify
check "verify passes on NTP when no PHC device exists" status_is 0
mv "$tmp/ptp_ena" "$root/dev/ptp_ena"
cp "$tmp/sources-phc" "$root/sources"

mkdir -p "$root/var/log/switch"
echo 'switch-nic: hugepages: hugepages-2048kB used=600 free=0' >"$root/var/log/switch/binance.log"
run verify
check "hugepage overrun fails verify" status_is 1
HFT_ROOT=$root bash "$here/run-binance.sh" --seconds 5 >"$tmp/out" 2>&1
check "run-binance refuses while verify fails" sh -c "[ $? = 1 ] && ! grep -q '^switch-nic ' '$calls'"
echo 'switch-nic: hugepages: hugepages-2048kB used=23 free=489' >>"$root/var/log/switch/binance.log"
run verify
check "latest hugepage log line passes verify" status_is 0
: >"$calls"
FAKE_CHECK_LONG=1 HFT_ROOT=$root bash "$here/run-binance.sh" --seconds 5 >"$tmp/out" 2>&1
check "run-binance pins switch-nic with rx_timestamps true leaving dut.json intact" sh -c "grep -q 'taskset -c 7 switch-nic --config $root/etc/switch/binance.json feed --seconds 5' '$calls' && grep -qx '  \"rx_timestamps\": true,' '$root/etc/switch/binance.json' && grep -qx '  \"rx_timestamps\": false,' '$root/etc/switch/dut.json'"
mv "$root/dev/ptp_ena" "$tmp/ptp_ena"
sed 's/^#\* PHC0/#- PHC0/; s/^\^- 169/^* 169/' "$tmp/sources-phc" >"$root/sources"
: >"$calls"
HFT_ROOT=$root bash "$here/run-binance.sh" --seconds 5 >"$tmp/out" 2>&1
check "run-binance refuses without PHC selected" sh -c "[ $? = 1 ] && ! grep -q '^taskset' '$calls'"
mv "$tmp/ptp_ena" "$root/dev/ptp_ena"
cp "$tmp/sources-phc" "$root/sources"

echo 7 >"$root/proc/irq/11/effective_affinity_list"
ln -sfn ../../drivers/ena "$root/sys/bus/pci/devices/0000:00:06.0/driver"
echo STOCK >"$root/sys/module/vfio_pci_core/srcversion"
run verify
check "verify fails on isolated IRQ, unbound data NIC, and stock vfio" sh -c "[ \$(cat '$tmp/status') = 1 ] && grep -q '^irqs: FAIL' '$tmp/out' && grep -q '^data: FAIL' '$tmp/out' && grep -q '^vfio_wc: FAIL' '$tmp/out'"

host
printf '%s\n' 'default via 10.0.0.1 dev ens5 metric 512' >"$tmp/routes"
rm -r "$root/sys/class/net/ens6"
run apply
check "apply refuses host with only management ENI" status_is 1
host
run apply --interface ens5
check "apply refuses --interface naming management ENI" status_is 1
host
nic ens7 0000:00:07.0 0a:00:00:00:00:07 ena
run apply
check "apply refuses ambiguous multiple data ENIs without --interface" status_is 1

fresh_apply
reboot
printf '%s\n' 'default via 10.0.0.1 dev ens6 metric 100' >"$tmp/routes"
: >"$calls"
run boot
check "boot refuses when default route moved without touching interfaces" sh -c "[ \$(cat '$tmp/status') = 1 ] && ! grep -q 'networkctl reload\\|flush\\|switch-netconf bind' '$calls'"

stub networkctl 'exit 1'
fresh_apply
check "failed staging reload fails apply without rebooting or binding" sh -c "[ \$(cat '$tmp/status') = 1 ] && ! grep -q 'systemctl reboot\\|flush\\|switch-netconf bind' '$calls'"
stub networkctl ""

fresh_apply
reboot
rm "$root/etc/systemd/network/00-switch-data.network"
mkdir "$root/etc/systemd/network/00-switch-data.network"
: >"$calls"
run boot
check "unwritable unmanaged config fails boot without touching interfaces" sh -c "[ \$(cat '$tmp/status') = 1 ] && ! grep -q 'networkctl reload\\|flush\\|switch-netconf bind' '$calls'"

host
echo 6,7 >"$root/sys/devices/system/cpu/cpu7/topology/thread_siblings_list"
echo 6,7 >"$root/sys/devices/system/cpu/cpu6/topology/thread_siblings_list"
echo 4,5 >"$root/sys/devices/system/cpu/cpu5/topology/thread_siblings_list"
echo 4,5 >"$root/sys/devices/system/cpu/cpu4/topology/thread_siblings_list"
: >"$root/lib/modules/6.1.0-test/kernel/drivers/vfio/pci/vfio-pci-core.ko.xz_no_wc"
run apply
check "junction skips app SMT sibling and isolates both cores" sh -c "grep -qx APP_CPU=7 '$root/etc/switch/host.env' && grep -qx JUNCTION_CPU=5 '$root/etc/switch/host.env' && grep -qx ISOLATED=4,5,6,7 '$root/etc/switch/host.env' && grep -qx HOUSEKEEPING=0,1,2,3 '$root/etc/switch/host.env'"

host
echo 6,7 >"$root/sys/devices/system/node/node0/cpulist"
echo 6,7 >"$root/sys/devices/system/cpu/cpu7/topology/thread_siblings_list"
run apply
check "one physical core on data NUMA node is refused" status_is 1

host
echo 0-1 >"$root/sys/devices/system/cpu/online"
echo 0-1 >"$root/sys/devices/system/node/node0/cpulist"
run apply
check "two cores without housekeeping are refused" status_is 1

host
echo 2-3 >"$root/sys/devices/system/node/node0/cpulist"
run apply
check "both selected CPUs stay on the data NUMA node" sh -c "grep -qx APP_CPU=3 '$root/etc/switch/host.env' && grep -qx JUNCTION_CPU=2 '$root/etc/switch/host.env' && grep -qx HOUSEKEEPING=0,1,4,5,6,7 '$root/etc/switch/host.env'"

host
: >"$root/lib/modules/6.1.0-test/kernel/drivers/vfio/pci/vfio-pci-core.ko.xz_no_wc"
echo PATCHED >"$root/sys/module/vfio_pci_core/srcversion"
(FAKE_ARCH=x86_64 run apply)
check "x86_64 adds clocksource=tsc" grep -qx "$want_args clocksource=tsc" "$tmp/grubby"
reboot
echo "ro $want_args clocksource=tsc" >"$root/proc/cmdline"
FAKE_ARCH=x86_64 HFT_ROOT=$root sh "$script" boot >/dev/null 2>&1
echo kvm-clock >"$root/sys/devices/system/clocksource/clocksource0/current_clocksource"
(FAKE_ARCH=x86_64 run verify)
check "x86_64 verify rejects non-tsc clocksource" status_is 1
echo tsc >"$root/sys/devices/system/clocksource/clocksource0/current_clocksource"
(FAKE_ARCH=x86_64 run verify)
check "x86_64 on tsc verifies clean" status_is 0
cp "$root/kmsg" "$tmp/kmsg"
{ cat "$tmp/kmsg"; echo "[  812.000002] clocksource: Marking clocksource 'tsc' as unstable"; } >"$root/kmsg"
(FAKE_ARCH=x86_64 run verify)
check "x86_64 verify fails on unstable TSC in dmesg" status_is 1
rm "$root/kmsg"
(FAKE_ARCH=x86_64 run verify)
check "x86_64 verify fails when dmesg cannot be read" status_is 1
{ cat "$tmp/kmsg"; echo "[  812.000002] clocksource: Marking clocksource 'tsc' as unstable"; } >"$root/kmsg"
run verify
check "non-x86_64 host skips x86 TSC dmesg check" status_is 0

# The DPDK build options must stay the Docker image's.
dockerfile=$here/../conduit/docker/Dockerfile
set -f
for opt in $(grep -o -- "-D[a-z_]*=[^ ]*" "$dockerfile" | tr -d "'\\\\"); do
    tr -d "'\\\\" <"$script" | grep -qF -- "$opt" || { echo "FAIL: hft-host.sh lacks the Dockerfile's meson option $opt"; fails=$((fails + 1)); }
done
set +f
check "the Dockerfile's meson options are all in hft-host.sh" [ "$(grep -o -- "-D[a-z_]*=" "$dockerfile" | wc -l)" -ge 7 ]

# A stock 25.11.3 (no stamp) or one built with another patch is rebuilt; the patched one is kept.
host
run build
check "a patched DPDK is not rebuilt" sh -c "! grep -q 'curl.*dpdk-25.11.3.tar.xz' '$calls'"
rm "$root/opt/dpdk/share/switch-dpdk.stamp"
run build
check "a stock DPDK (no stamp) is rebuilt" called "curl .*dpdk-25.11.3.tar.xz"
echo "dpdk-25.11.3 3719acc586b310c4f60ba230683bf4f1e12c6f2f5bee11f7c01b1bbd0ded7490 patch 0000" >"$root/opt/dpdk/share/switch-dpdk.stamp"
: >"$calls"
run build
check "a DPDK built with another patch is rebuilt" called "curl .*dpdk-25.11.3.tar.xz"
check "the patch hft-host.sh applies is in the repository" [ -s "$patch_file" ]

# Standard AL2023 6.18 already supplies ENA WC. No headers, source download or *_no_wc marker.
native_host() {
    host
    FAKE_KERNEL=${1:-6.18.56-125.164.amzn2023.aarch64}
    FAKE_SRCVERSION=NATIVE
    export FAKE_KERNEL FAKE_SRCVERSION
    native_module=$root/lib/modules/$FAKE_KERNEL/kernel/drivers/vfio/pci/vfio-pci-core.ko.zst
    mkdir -p "$(dirname "$native_module")"
    : >"$native_module"
    FAKE_RPM_DIGEST=$(sha256sum "$native_module" | cut -d' ' -f1)
    export FAKE_RPM_DIGEST
    echo NATIVE >"$root/sys/module/vfio_pci_core/srcversion"
}

native_checksum=$(command -v sha256sum)
stub sha256sum "case \"\$1\" in --*) exit 2 ;; esac; exec '$native_checksum' \"\$@\""

native_host
run apply
check "official 6.18 apply reboots for cmdline without VFIO rebuild" sh -c "[ \$(cat '$tmp/status') = 100 ] && ! grep -q 'kernel-devel\\|amzn-drivers' '$calls' && grep -q '^rpm -qf ' '$calls'"
reboot
run boot
check "native WC boot succeeds" status_is 0
run verify
check "native 6.18 host verifies without legacy backup marker" status_is 0
: >"$calls"
run apply
check "native reapply after reboot is idempotent" sh -c "[ \$(cat '$tmp/status') = 0 ] && ! grep -q '^systemctl reboot' '$calls'"

echo DIFFERENT >"$root/sys/module/vfio_pci_core/srcversion"
run verify
check "native WC rejects loaded module differing from disk" status_is 1
run apply
check "native apply reboots to replace different loaded module" status_is 100

native_host
printf 'changed module bytes\n' >>"$native_module"
run apply
check "modified 6.18 module is refused without fallback or reboot" sh -c "[ \$(cat '$tmp/status') = 1 ] && ! grep -q 'kernel-devel\\|amzn-drivers\\|systemctl reboot' '$calls'"
run verify
check "verify rejects modified native module" status_is 1

native_host
FAKE_RPM_ID="custom-kernel Amazon Linux $FAKE_KERNEL"
export FAKE_RPM_ID
: >"${native_module}_no_wc"
run apply
check "native WC refuses untrusted RPM provenance" status_is 1

native_host
FAKE_SRCVERSION=
export FAKE_SRCVERSION
: >"$root/sys/module/vfio_pci_core/srcversion"
run verify
check "empty srcversion cannot verify WC" status_is 1

host
run apply
check "legacy kernel fails cleanly without reboot when kernel-devel is missing" sh -c "[ \$(cat '$tmp/status') = 1 ] && ! grep -q '^systemctl reboot' '$calls'"

if [ "$fails" -ne 0 ]; then
    echo "test-hft-host: $fails failed"
    exit 1
fi
echo "test-hft-host: all passed"
