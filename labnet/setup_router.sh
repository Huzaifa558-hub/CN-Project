#!/usr/bin/env bash
set -euo pipefail

sysctl -w net.ipv4.ip_forward=1 >/dev/null 2>&1 || true
echo "[router] ip_forward=$(cat /proc/sys/net/ipv4/ip_forward)"

SERVER_IF=$(ip -o -4 addr show | awk '/10\.10\.0\./ {print $2; exit}')
CAMPUS_IF=$(ip -o -4 addr show | awk '/10\.10\.1\./ {print $2; exit}')
BROADBAND_IF=$(ip -o -4 addr show | awk '/10\.10\.2\./ {print $2; exit}')
MOBILE_IF=$(ip -o -4 addr show | awk '/10\.10\.3\./ {print $2; exit}')
SECURITY_IF=$(ip -o -4 addr show | awk '/10\.10\.99\./ {print $2; exit}')

echo "[router] Interfaces: server=$SERVER_IF campus=$CAMPUS_IF broadband=$BROADBAND_IF mobile=$MOBILE_IF security=$SECURITY_IF"

for iface in "$SERVER_IF" "$CAMPUS_IF" "$BROADBAND_IF" "$MOBILE_IF" "$SECURITY_IF"; do
    [ -n "$iface" ] && tc qdisc del dev "$iface" root 2>/dev/null || true
done
iptables -F
iptables -t nat -F
iptables -P FORWARD DROP

# Campus NAT: SNAT/MASQUERADE campus clients (10.10.1.0/24) behind router IP (10.10.0.2)
iptables -t nat -A POSTROUTING -s 10.10.1.0/24 -o "$SERVER_IF" -j MASQUERADE

# Security host isolation: 10.10.99.0/24 can ONLY reach exam servers (10.10.0.0/24) on TCP port 9100
iptables -A FORWARD -s 10.10.99.0/24 -d 10.10.0.0/24 -p tcp --dport 9100 -j ACCEPT
iptables -A FORWARD -s 10.10.0.0/24 -d 10.10.99.0/24 -p tcp --sport 9100 -j ACCEPT

# Allow forwarding between legitimate client subnets and server_net only (prevent inter-client bypass)
for client_net in 10.10.1.0/24 10.10.2.0/24 10.10.3.0/24; do
    iptables -A FORWARD -s "$client_net" -d 10.10.0.0/24 -j ACCEPT
    iptables -A FORWARD -s 10.10.0.0/24 -d "$client_net" -j ACCEPT
done

# Downstream shaping (router -> client groups; shared group bandwidth)
if [ -n "$CAMPUS_IF" ]; then
    tc qdisc add dev "$CAMPUS_IF" root handle 1: netem delay 2ms
    tc qdisc add dev "$CAMPUS_IF" parent 1:1 handle 10: tbf rate 100mbit burst 128kb latency 50ms
fi

if [ -n "$BROADBAND_IF" ]; then
    tc qdisc add dev "$BROADBAND_IF" root handle 1: netem delay 15ms loss 0.1%
    tc qdisc add dev "$BROADBAND_IF" parent 1:1 handle 10: tbf rate 10mbit burst 32kb latency 100ms
fi

if [ -n "$MOBILE_IF" ]; then
    tc qdisc add dev "$MOBILE_IF" root handle 1: netem delay 60ms 20ms distribution normal loss 2%
    tc qdisc add dev "$MOBILE_IF" parent 1:1 handle 10: tbf rate 2mbit burst 16kb latency 200ms
fi

# Upstream shaping (clients -> server) on SERVER_IF using fwmark + HTB + netem
if [ -n "$SERVER_IF" ]; then
    iptables -t mangle -F
    iptables -t mangle -A PREROUTING -s 10.10.1.0/24 -j MARK --set-mark 1
    iptables -t mangle -A PREROUTING -s 10.10.2.0/24 -j MARK --set-mark 2
    iptables -t mangle -A PREROUTING -s 10.10.3.0/24 -j MARK --set-mark 3

    tc qdisc add dev "$SERVER_IF" root handle 1: htb default 99
    tc class add dev "$SERVER_IF" parent 1: classid 1:1 htb rate 100mbit ceil 100mbit
    tc class add dev "$SERVER_IF" parent 1: classid 1:2 htb rate 10mbit ceil 10mbit
    tc class add dev "$SERVER_IF" parent 1: classid 1:3 htb rate 2mbit ceil 2mbit
    tc class add dev "$SERVER_IF" parent 1: classid 1:99 htb rate 1000mbit ceil 1000mbit

    tc qdisc add dev "$SERVER_IF" parent 1:1 handle 11: netem delay 2ms
    tc qdisc add dev "$SERVER_IF" parent 1:2 handle 12: netem delay 15ms loss 0.1%
    tc qdisc add dev "$SERVER_IF" parent 1:3 handle 13: netem delay 60ms 20ms distribution normal loss 2%

    tc filter add dev "$SERVER_IF" protocol ip parent 1: prio 1 handle 1 fw flowid 1:1
    tc filter add dev "$SERVER_IF" protocol ip parent 1: prio 2 handle 2 fw flowid 1:2
    tc filter add dev "$SERVER_IF" protocol ip parent 1: prio 3 handle 3 fw flowid 1:3
fi

echo "[router] Shaping and NAT active."
exec sleep infinity