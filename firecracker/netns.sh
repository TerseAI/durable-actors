#!/bin/sh
# Every guest keeps its snapshot's address (172.16.0.2) and every tap0 one MAC, so a restored
# guest's address and gateway are right in any cell.
# Guests may reach DNS, SANDBOXD_EGRESS_ALLOW and the internet: no private, link-local or
# metadata addresses, no other guest, nothing else on the host.
# SANDBOXD_INGRESS_SOURCES: optional comma-separated CIDRs that may reach the cell ports
# besides the host.
set -eu
# Linux 7.x refuses an unprivileged attach to a tap without an owner, so tap0 belongs to the
# cell's jail uid (FIRST_UID + cell in jail.rs).
if [ "${1:-}" = cell ]; then
    n=$2
    ns=fc$n
    ip netns del "$ns" 2>/dev/null || true
    ip link del "fcv$n" 2>/dev/null || true
    ip netns add "$ns"
    ip link add "fcv$n" type veth peer name veth0 netns "$ns"
    ip addr add "10.200.$((n / 64)).$((n % 64 * 4 + 1))/30" dev "fcv$n"
    ip link set "fcv$n" up
    ip -n "$ns" -batch - <<BATCH
link set lo up
addr add 10.200.$((n / 64)).$((n % 64 * 4 + 2))/30 dev veth0
link set veth0 up
route add default via 10.200.$((n / 64)).$((n % 64 * 4 + 1))
tuntap add tap0 mode tap user $((100000 + n))
link set tap0 address 02:fc:00:00:00:01
link set tap0 mtu 1460
addr add 172.16.0.1/30 dev tap0
link set tap0 up
BATCH
    ip netns exec "$ns" sysctl -qw net.ipv4.ip_forward=1
    cache_dnat=
    if [ -n "${SANDBOXD_CODE_CACHE_URL:-}" ]; then
        # Guests reach the node's code cache at their gateway, so snapshots name no node.
        cache=${SANDBOXD_CODE_CACHE_URL#*://}
        cache=${cache%%/*}
        cache_dnat="-A PREROUTING -i tap0 -d 172.16.0.1 -p tcp --dport ${cache##*:} -j DNAT --to-destination $cache"
    fi
    ip netns exec "$ns" iptables-restore <<RULES
*nat
:PREROUTING ACCEPT [0:0]
:INPUT ACCEPT [0:0]
:OUTPUT ACCEPT [0:0]
:POSTROUTING ACCEPT [0:0]
-A PREROUTING -i veth0 -p tcp -m multiport --dports 7101,7102 -j DNAT --to-destination 172.16.0.2
$cache_dnat
-A POSTROUTING -o veth0 -j MASQUERADE
COMMIT
RULES
    # A stopped VM's tap0 has no carrier, so traffic for it falls back to veth0 and its
    # sender gets a reset.
    ip netns exec "$ns" sysctl -qw net.ipv4.conf.all.ignore_routes_with_linkdown=1 &&
        ip netns exec "$ns" iptables -A FORWARD -i veth0 -o veth0 -p tcp -j REJECT --reject-with tcp-reset ||
        echo "netns setup: connections to a stopped VM in $ns are not reset" >&2
    exit 0
fi
count=${1:?Pass the number of VM cells}
dns=${SANDBOXD_GUEST_DNS:-169.254.169.254}
started=$(date +%s)
sysctl -qw net.ipv4.ip_forward=1
# The ARP table is shared by every namespace and each running VM takes about three entries; the
# default cap of 1024 stops new VMs from reaching anything at ~340.
sysctl -qw net.ipv4.neigh.default.gc_thresh1=16384 net.ipv4.neigh.default.gc_thresh2=32768 \
    net.ipv4.neigh.default.gc_thresh3=65536
for chain in PREROUTING OUTPUT; do
    iptables -t nat -S "$chain" | grep -- '-j FC-INGRESS' | sed 's/^-A/-D/' | while read -r rule; do
        iptables -t nat $rule
    done
done
iptables -t nat -D POSTROUTING -s 10.200.0.0/16 ! -d 10.200.0.0/16 -j MASQUERADE 2>/dev/null || true
iptables -D FORWARD -i fcv+ -j FC-EGRESS 2>/dev/null || true
iptables -D FORWARD -o fcv+ -j ACCEPT 2>/dev/null || true
iptables -D INPUT -i fcv+ -j FC-HOST 2>/dev/null || true
if command -v ip6tables >/dev/null 2>&1; then
    ip6tables -D FORWARD -i fcv+ -j DROP 2>/dev/null || true
    ip6tables -I FORWARD -i fcv+ -j DROP || echo "netns setup: IPv6 from guests not dropped" >&2
fi
{
    echo '*nat'
    echo ':FC-INGRESS - [0:0]'
    dnat=FC-INGRESS
    if [ -n "${SANDBOXD_INGRESS_SOURCES:-}" ]; then
        dnat=FC-INGRESS-CELLS
        echo ":$dnat - [0:0]"
        echo "-A FC-INGRESS -m addrtype --src-type LOCAL -j $dnat"
        for source in $(echo "$SANDBOXD_INGRESS_SOURCES" | tr ',' ' '); do
            echo "-A FC-INGRESS -s $source -j $dnat"
        done
    fi
    echo '-A POSTROUTING -s 10.200.0.0/16 ! -d 10.200.0.0/16 -j MASQUERADE'
    # Only connections to cell ports walk the per-cell rules.
    ports="20000:$((20001 + 2 * count))"
    echo "-A PREROUTING -p tcp --dport $ports -j FC-INGRESS"
    echo "-A OUTPUT -p tcp --dport $ports -m addrtype --dst-type LOCAL -j FC-INGRESS"
    n=0
    while [ "$n" -le "$count" ]; do
        guest="10.200.$((n / 64)).$((n % 64 * 4 + 2))"
        echo "-A $dnat -p tcp --dport $((20000 + 2 * n)) -j DNAT --to-destination $guest:7101"
        echo "-A $dnat -p tcp --dport $((20001 + 2 * n)) -j DNAT --to-destination $guest:7102"
        n=$((n + 1))
    done
    echo COMMIT
    echo '*filter'
    echo ':FC-EGRESS - [0:0]'
    echo ':FC-HOST - [0:0]'
    # Let in what the DNAT rules send to guests, whatever FORWARD's policy is.
    echo '-I FORWARD -o fcv+ -j ACCEPT'
    echo '-I FORWARD -i fcv+ -j FC-EGRESS'
    # Guests' traffic to the host's own addresses skips FORWARD.
    echo '-I INPUT -i fcv+ -j FC-HOST'
    echo '-A FC-EGRESS -o fcv+ -j DROP'
    for chain in FC-EGRESS FC-HOST; do
        echo "-A $chain -m conntrack --ctstate INVALID -j DROP"
        echo "-A $chain -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT"
        echo "-A $chain -d $dns -p udp --dport 53 -j ACCEPT"
        echo "-A $chain -d $dns -p tcp --dport 53 -j ACCEPT"
        for allowed in ${SANDBOXD_EGRESS_ALLOW:-}; do
            # A Service address is rewritten to a pod's before these chains see the packet.
            echo "-A $chain -p tcp -m conntrack --ctorigdst ${allowed%:*} --ctorigdstport ${allowed##*:} -j ACCEPT"
        done
    done
    echo '-A FC-HOST -j DROP'
    for private in 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 169.254.0.0/16 127.0.0.0/8 100.64.0.0/10; do
        echo "-A FC-EGRESS -d $private -j DROP"
    done
    echo '-A FC-EGRESS -j ACCEPT'
    echo COMMIT
} | iptables-restore --noflush
seq 0 "$count" | xargs -P 32 -I{} "$0" cell {}
echo "netns setup: $count cells in $(($(date +%s) - started)) s"
