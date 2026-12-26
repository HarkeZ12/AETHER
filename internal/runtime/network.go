package runtime

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"strings"
	"time"
)

const (
	bridge        = "aether0"
	bridgeAddress = "10.200.0.1"
	bridgeSubnet  = "10.200.0.0/24"
	// Without a fixed one, a bridge borrows the hardware address of one of its
	// links. It would change when that instance ends, while others remember it.
	bridgeMAC = "02:ae:00:00:00:01"

	// Host ports an instance may be published on, as fixed by the contract.
	FirstPort = 22000
	LastPort  = 22099
)

// Port publishes an instance's port on the worker.
type Port struct {
	Host int `json:"host"` // FirstPort to LastPort
	App  int `json:"app"`
}

func (p Port) validate() error {
	if p == (Port{}) {
		return nil // not published
	}
	if p.Host < FirstPort || p.Host > LastPort {
		return fmt.Errorf("host port must be %d to %d", FirstPort, LastPort)
	}
	if p.App < 1 || p.App > 65535 {
		return errors.New("application port must be 1 to 65535")
	}
	return nil
}

// Address is the instance's own IP. Deriving it from the unique host port
// avoids a second allocation that could run out of step.
func (p Port) Address() string { return fmt.Sprintf("10.200.0.%d", 10+p.Host-FirstPort) }

// mac is the instance's hardware address. The worker remembers for a while which
// one belongs to an IP. With a random address, the next instance on this port
// would be unreachable until the worker forgets the old one.
func (p Port) mac() string { return fmt.Sprintf("02:ae:00:00:%02x:%02x", p.Host>>8, p.Host&0xff) }

// link is the worker's end of the instance's cable. The kernel refuses a second
// link with the same name, which also reserves the port.
func (p Port) link() string { return fmt.Sprintf("aep%d", p.Host) }

// NetworkRules lists everything instances may talk to. All else is refused.
type NetworkRules struct {
	Database netip.AddrPort // the only destination instances may open connections to
	Proxies  []netip.Addr   // the only outside addresses that may reach published ports
}

func (r NetworkRules) validate() error {
	if !r.Database.IsValid() || !r.Database.Addr().Is4() || r.Database.Port() == 0 {
		return errors.New("database must be an IPv4 address and port")
	}
	if len(r.Proxies) == 0 {
		return errors.New("at least one proxy address is needed")
	}
	for _, p := range r.Proxies {
		if !p.Is4() {
			return fmt.Errorf("proxy %s is not an IPv4 address", p)
		}
	}
	return nil
}

// SetupNetwork creates the bridge and firewall, or updates the rules without
// disturbing running instances.
func SetupNetwork(r NetworkRules) error {
	if err := r.validate(); err != nil {
		return err
	}
	// The firewall comes first: a bridge must never exist without it.
	if err := pipe(r.script(), "nft", "-f", "-"); err != nil {
		return err
	}
	if _, err := os.Stat("/sys/class/net/" + bridge); os.IsNotExist(err) {
		if err := pipe("link add "+bridge+" type bridge\n"+
			"addr add "+bridgeAddress+"/24 dev "+bridge+"\n", "ip", "-batch", "-"); err != nil {
			return err
		}
	}
	if err := pipe("link set "+bridge+" address "+bridgeMAC+" up\n", "ip", "-batch", "-"); err != nil {
		return err
	}
	return os.WriteFile("/proc/sys/net/ipv4/ip_forward", []byte("1"), 0)
}

// script is one nftables transaction: either all of it applies or none. The
// ports map is not flushed, because it belongs to the running instances.
func (r NetworkRules) script() string {
	var proxies []string
	for _, p := range r.Proxies {
		proxies = append(proxies, p.String())
	}
	return strings.NewReplacer(
		"BRIDGE", `"`+bridge+`"`,
		"SUBNET", bridgeSubnet,
		"DATABASE", fmt.Sprintf("%s . %d", r.Database.Addr(), r.Database.Port()),
		"PROXIES", strings.Join(proxies, ", "),
	).Replace(`
add table inet aether
add map inet aether ports { type inet_service : ipv4_addr . inet_service; }
add set inet aether database { type ipv4_addr . inet_service; }
add set inet aether proxies { type ipv4_addr; }
flush set inet aether database
flush set inet aether proxies
add element inet aether database { DATABASE }
add element inet aether proxies { PROXIES }

add chain inet aether prerouting { type nat hook prerouting priority dstnat; }
add chain inet aether postrouting { type nat hook postrouting priority srcnat; }
add chain inet aether forward { type filter hook forward priority filter; }
add chain inet aether input { type filter hook input priority filter; }
flush chain inet aether prerouting
flush chain inet aether postrouting
flush chain inet aether forward
flush chain inet aether input

# A published port on the worker leads to the instance.
add rule inet aether prerouting iifname != BRIDGE fib daddr type local dnat ip to tcp dport map @ports
# The database sees the worker's address, since it has no route to SUBNET.
add rule inet aether postrouting ip saddr SUBNET oifname != BRIDGE masquerade

# Through the worker: out only to the database, in only from the proxies.
add rule inet aether forward iifname BRIDGE ct state established,related accept
add rule inet aether forward iifname BRIDGE ip daddr . tcp dport @database accept
add rule inet aether forward iifname BRIDGE reject
add rule inet aether forward oifname BRIDGE ct state established,related accept
add rule inet aether forward oifname BRIDGE ct status dnat ip saddr @proxies accept
add rule inet aether forward oifname BRIDGE drop

# To the worker itself: only replies, such as those to readiness checks.
add rule inet aether input iifname BRIDGE ct state established,related accept
add rule inet aether input iifname BRIDGE reject
`)
}

// setupNetwork configures the network namespace of pid. An unpublished instance
// gets a working loopback and nothing else.
func (p Port) setupNetwork(pid int) error {
	inside := "link set lo up\n"
	if p != (Port{}) {
		if err := p.connect(pid); err != nil {
			return err
		}
		inside += "addr add " + p.Address() + "/24 dev eth0\n" +
			"link set eth0 up\n" +
			"route add default via " + bridgeAddress + "\n"
	}
	return pipe(inside, "nsenter", fmt.Sprintf("--net=/proc/%d/ns/net", pid), "ip", "-batch", "-")
}

func (p Port) connect(pid int) error {
	if _, err := os.Stat("/sys/class/net/" + bridge); err != nil {
		return errors.New("the worker network is not set up: run aether network up")
	}
	// The kernel removes the link of a killed instance in the background, so
	// the name can stay taken for a moment.
	for range 20 {
		err := p.tryConnect(pid)
		if err == nil || !strings.Contains(err.Error(), "File exists") {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("port %d is already in use", p.Host)
}

func (p Port) tryConnect(pid int) error {
	// Keeps forget from deleting the entry of a port that was just taken.
	worker, err := lockWorker()
	if err != nil {
		return err
	}
	defer worker.Close()
	if err := pipe(fmt.Sprintf("link add %s type veth peer name eth0 address %s netns %d\n", p.link(), p.mac(), pid), "ip", "-batch", "-"); err != nil {
		return err
	}
	// Isolated bridge ports can reach the worker but not each other.
	err = pipe(fmt.Sprintf("link set %[1]s master %[2]s\nlink set %[1]s type bridge_slave isolated on\nlink set %[1]s up\n",
		p.link(), bridge), "ip", "-batch", "-")
	if err == nil {
		// A killed aether may have left an entry for this port.
		err = pipe(fmt.Sprintf("destroy element inet aether ports { %[1]d }\nadd element inet aether ports { %[1]d : %[2]s . %[3]d }\n",
			p.Host, p.Address(), p.App), "nft", "-f", "-")
	}
	if err != nil {
		p.disconnect()
	}
	return err
}

// disconnect frees the port. Only the instance that connected it may call this.
func (p Port) disconnect() {
	pipe(fmt.Sprintf("destroy element inet aether ports { %d }\n", p.Host), "nft", "-f", "-")
	pipe("link del "+p.link()+"\n", "ip", "-batch", "-")
}

// forget deletes the entry a killed instance left, unless the port has a new
// owner. The caller holds the worker lock.
func (p Port) forget() error {
	if p == (Port{}) {
		return nil
	}
	if _, err := os.Stat("/sys/class/net/" + p.link()); err == nil {
		return nil
	}
	// Without the firewall, as after a reboot, there is no entry either.
	if exec.Command("nft", "list", "map", "inet", "aether", "ports").Run() != nil {
		return nil
	}
	return pipe(fmt.Sprintf("destroy element inet aether ports { %d }\n", p.Host), "nft", "-f", "-")
}

// pipe runs a command with input as its standard input.
func pipe(input, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Stdin = strings.NewReader(input)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(out)))
	}
	return nil
}
