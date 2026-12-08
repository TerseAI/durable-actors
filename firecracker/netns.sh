#!/bin/sh
# One network namespace per VM slot, 32 set up at a time. Every guest keeps the template's address,
# 172.16.0.2 behind tap0; its namespace NATs it to 10.200.<n/64>.<n%64*4+2>. The host's ports
# 20000+2n and 20001+2n forward to the guest's host and assignment ports. Namespace 0 builds
# templates. Every tap0 has one MAC, so the gateway a snapshot's guest knows is right in any slot.
#
# Guests get the sandbox egress policy of the GKE sandboxes: DNS, the addresses in
# FC_AGENT_EGRESS_ALLOW (ip:port, space-separated) and the public internet; no private, shared,
# link-local, metadata, multicast or reserved addresses, none of the ranges in FC_AGENT_EGRESS_DENY
# (CIDRs, space-separated: the cluster's Pod and Service ranges where they are public ones), no
# other guest, and nothing on the host itself but DNS and those addresses. A destination is
# refused both as the guest addressed it and as a Service rewrote it. Guests have no IPv6: it is
# off in their namespaces and on the host's end of each, and dropped from them besides.
#
# Any address that reaches the host's ports reaches the guests' unless FC_INGRESS_SOURCES
# (CIDRs, comma-separated) names the ones that may; the host itself always may.
set -eu
if [ "${1:-}" = slot ]; then
    n=$2
    ns=fc$n
    ip netns del "$ns" 2>/dev/null || true
    ip link del "fcv$n" 2>/dev/null || true
    ip netns add "$ns"
    ip link add "fcv$n" type veth peer name veth0 netns "$ns"
    if [ -e /proc/sys/net/ipv6 ]; then
        ip netns exec "$ns" sysctl -qw net.ipv6.conf.all.disable_ipv6=1 net.ipv6.conf.default.disable_ipv6=1
        sysctl -qw "net.ipv6.conf.fcv$n.disable_ipv6=1"
    fi
    ip addr add "10.200.$((n / 64)).$((n % 64 * 4 + 1))/30" dev "fcv$n"
    ip link set "fcv$n" up
    ip -n "$ns" -batch - <<BATCH
link set lo up
addr add 10.200.$((n / 64)).$((n % 64 * 4 + 2))/30 dev veth0
link set veth0 up
route add default via 10.200.$((n / 64)).$((n % 64 * 4 + 1))
tuntap add tap0 mode tap
link set tap0 address 02:fc:00:00:00:01
link set tap0 mtu 1460
addr add 172.16.0.1/30 dev tap0
link set tap0 up
BATCH
    ip netns exec "$ns" sysctl -qw net.ipv4.ip_forward=1
    ip netns exec "$ns" iptables-restore <<RULES
*nat
:PREROUTING ACCEPT [0:0]
:INPUT ACCEPT [0:0]
:OUTPUT ACCEPT [0:0]
:POSTROUTING ACCEPT [0:0]
-A PREROUTING -i veth0 -p tcp -m multiport --dports 7101,7102 -j DNAT --to-destination 172.16.0.2
-A POSTROUTING -o veth0 -j MASQUERADE
COMMIT
RULES
    # A stopped VM leaves tap0 without a carrier. Its route is then skipped, so packets for the
    # guest turn back to veth0, where their sender gets a reset instead of silence.
    ip netns exec "$ns" sysctl -qw net.ipv4.conf.all.ignore_routes_with_linkdown=1 &&
        ip netns exec "$ns" iptables -A FORWARD -i veth0 -o veth0 -p tcp -j REJECT --reject-with tcp-reset ||
        echo "netns setup: connections to a stopped VM in $ns are not reset" >&2
    exit 0
fi
count=${1:?Pass the number of VM slots}
dns=${FC_AGENT_GUEST_DNS:-169.254.169.254}
started=$(date +%s)
sysctl -qw net.ipv4.ip_forward=1
# The ARP table is shared by every namespace and each running VM takes about three entries; the
# default cap of 1024 stops new VMs from reaching anything at ~340.
sysctl -qw net.ipv4.neigh.default.gc_thresh1=16384 net.ipv4.neigh.default.gc_thresh2=32768 \
    net.ipv4.neigh.default.gc_thresh3=65536
# A restarted agent replaces its rules instead of stacking them.
iptables -t nat -D PREROUTING -j FC-INGRESS 2>/dev/null || true
iptables -t nat -D OUTPUT -m addrtype --dst-type LOCAL -j FC-INGRESS 2>/dev/null || true
iptables -t nat -D POSTROUTING -s 10.200.0.0/16 ! -d 10.200.0.0/16 -j MASQUERADE 2>/dev/null || true
iptables -D FORWARD -i fcv+ -j FC-EGRESS 2>/dev/null || true
iptables -D FORWARD -o fcv+ -j ACCEPT 2>/dev/null || true
iptables -D INPUT -i fcv+ -j FC-HOST 2>/dev/null || true
if command -v ip6tables >/dev/null 2>&1; then
    for chain in FORWARD INPUT; do
        ip6tables -D "$chain" -i fcv+ -j DROP 2>/dev/null || true
        ip6tables -I "$chain" -i fcv+ -j DROP || echo "netns setup: IPv6 from guests not dropped" >&2
    done
fi
{
    echo '*nat'
    echo ':FC-INGRESS - [0:0]'
    ports=FC-INGRESS
    if [ -n "${FC_INGRESS_SOURCES:-}" ]; then
        ports=FC-INGRESS-PORTS
        echo ":$ports - [0:0]"
        echo "-A FC-INGRESS -m addrtype --src-type LOCAL -j $ports"
        for source in $(echo "$FC_INGRESS_SOURCES" | tr ',' ' '); do
            echo "-A FC-INGRESS -s $source -j $ports"
        done
    fi
    echo '-A POSTROUTING -s 10.200.0.0/16 ! -d 10.200.0.0/16 -j MASQUERADE'
    echo '-A PREROUTING -j FC-INGRESS'
    # Clients on the host itself reach guests through the same ports.
    echo '-A OUTPUT -m addrtype --dst-type LOCAL -j FC-INGRESS'
    n=0
    while [ "$n" -le "$count" ]; do
        guest="10.200.$((n / 64)).$((n % 64 * 4 + 2))"
        echo "-A $ports -p tcp --dport $((20000 + 2 * n)) -j DNAT --to-destination $guest:7101"
        echo "-A $ports -p tcp --dport $((20001 + 2 * n)) -j DNAT --to-destination $guest:7102"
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
        for allowed in ${FC_AGENT_EGRESS_ALLOW:-}; do
            # A Service address is rewritten to a pod's before these chains see the packet.
            echo "-A $chain -p tcp -m conntrack --ctorigdst ${allowed%:*} --ctorigdstport ${allowed##*:} -j ACCEPT"
        done
    done
    echo '-A FC-HOST -j DROP'
    for private in 0.0.0.0/8 10.0.0.0/8 100.64.0.0/10 127.0.0.0/8 169.254.0.0/16 172.16.0.0/12 \
        192.0.0.0/24 192.168.0.0/16 198.18.0.0/15 224.0.0.0/4 240.0.0.0/4 ${FC_AGENT_EGRESS_DENY:-}; do
        echo "-A FC-EGRESS -d $private -j DROP"
        echo "-A FC-EGRESS -m conntrack --ctorigdst $private -j DROP"
    done
    echo '-A FC-EGRESS -j ACCEPT'
    echo COMMIT
} | iptables-restore --noflush
seq 0 "$count" | xargs -P 32 -I{} "$0" slot {}
echo "netns setup: $count slots in $(($(date +%s) - started)) s"
