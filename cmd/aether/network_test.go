package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The test binary doubles as a small network tool, so that it can run inside
// images and network namespaces.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "net-tool" {
		if err := netTool(os.Args[2], os.Args[3:]); err != nil {
			fmt.Println(err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func netTool(mode string, args []string) error {
	switch mode {
	case "serve": // name or @replica, addresses...
		if args[0] == "@replica" {
			args[0] = os.Getenv("AETHER_REPLICA_ID")
		}
		errs := make(chan error)
		for _, address := range args[1:] {
			l, err := net.Listen("tcp", address)
			if err != nil {
				return err
			}
			go func() {
				errs <- http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					fmt.Fprint(w, args[0])
				}))
			}()
		}
		fmt.Print("ready")
		return <-errs
	case "get": // source address or "", target
		dialer := &net.Dialer{Timeout: time.Second}
		if args[0] != "" {
			dialer.LocalAddr = &net.TCPAddr{IP: net.ParseIP(args[0])}
		}
		client := http.Client{Transport: &http.Transport{DialContext: dialer.DialContext}, Timeout: 2 * time.Second}
		resp, err := client.Get("http://" + args[1])
		if err != nil {
			return err
		}
		body, err := io.ReadAll(resp.Body)
		fmt.Print(string(body))
		return err
	}
	return fmt.Errorf("unknown mode %q", mode)
}

// The tests stand in for the lab with a second network namespace: it plays the
// management host, with the database, the proxy and a raft-kv API on it.
const (
	mgmtNS     = "aether-test-mgmt"
	workerAddr = "10.201.0.1"
	mgmtAddr   = "10.201.0.2" // allowed as proxy
	otherAddr  = "10.201.0.3" // not allowed
	database   = mgmtAddr + ":5432"
)

func sh(t *testing.T, script string) string {
	t.Helper()
	out, err := exec.Command("sh", "-ec", script).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v: %s", script, err, out)
	}
	return strings.TrimSpace(string(out))
}

func networkUp(t *testing.T) {
	t.Helper()
	sh(t, vmBinary(t)+" network up --database "+database+" --proxy "+mgmtAddr)
}

// newLab sets up the namespace, the firewall and an image with the tool in it.
func newLab(t *testing.T) (root string) {
	t.Helper()
	root = newImage(t, boxManifest)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	sh(t, "install -m 755 "+self+" "+filepath.Join(root, "images/box/rootfs/bin/tool"))

	remove := "ip netns del " + mgmtNS + " 2>/dev/null || true; ip link del aetest 2>/dev/null || true"
	sh(t, remove)
	t.Cleanup(func() { sh(t, remove) })
	sh(t, "ip netns add "+mgmtNS+
		"; ip link add aetest type veth peer name eth0 netns "+mgmtNS+
		"; ip addr add "+workerAddr+"/24 dev aetest; ip link set aetest up"+
		"; ip -n "+mgmtNS+" addr add "+mgmtAddr+"/24 dev eth0; ip -n "+mgmtNS+" addr add "+otherAddr+"/24 dev eth0"+
		"; ip -n "+mgmtNS+" link set eth0 up; ip -n "+mgmtNS+" link set lo up")
	networkUp(t)
	sh(t, "nft flush map inet aether ports") // from a test run that was cut off
	startReady(t, exec.Command("ip", "netns", "exec", mgmtNS, self, "net-tool", "serve", "management", ":5432", ":8001"))
	return root
}

func startInstance(t *testing.T, root, name string, port int) *exec.Cmd {
	t.Helper()
	return start(t, "--root", root, "--image", "box", "--publish", fmt.Sprintf("%d:8080", port),
		"tool", "net-tool", "serve", name, ":8080")
}

// get fetches target from the VM itself, or from a namespace if ns is set.
func get(t *testing.T, ns, source, target string) (string, error) {
	t.Helper()
	self, _ := os.Executable()
	args := []string{self, "net-tool", "get", source, target}
	if ns != "" {
		args = append([]string{"ip", "netns", "exec", ns}, args...)
	}
	out, err := exec.Command(args[0], args[1:]...).Output()
	return string(out), err
}

func expectBody(t *testing.T, ns, source, target, want string) {
	t.Helper()
	if got, err := get(t, ns, source, target); err != nil || got != want {
		t.Errorf("%s from %q %s: got %q, %v, want %q", target, ns, source, got, err, want)
	}
}

func TestInstancesAnswerOnTheirPorts(t *testing.T) {
	root := newLab(t)
	first := startInstance(t, root, "one", 22001)
	startInstance(t, root, "two", 22002)
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22001", "one")
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22002", "two")
	// Readiness checks go straight from the worker to the instance.
	expectBody(t, "", "", "10.200.0.11:8080", "one")

	// Updating the rules must not disconnect running instances.
	networkUp(t)
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22001", "one")

	if got, err := get(t, mgmtNS, otherAddr, workerAddr+":22001"); err == nil {
		t.Errorf("an address that is not a proxy got %q", got)
	}
	first.Process.Kill()
	first.Wait()
	if got, err := get(t, mgmtNS, mgmtAddr, workerAddr+":22001"); err == nil {
		t.Errorf("a dead instance answered %q", got)
	}
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22002", "two")
}

func TestInstanceReachesOnlyTheDatabase(t *testing.T) {
	root := newLab(t)
	self, _ := os.Executable()
	startReady(t, exec.Command(self, "net-tool", "serve", "worker", ":9000")) // stands in for the agent
	startInstance(t, root, "neighbour", 22002)

	linkLocal := strings.Fields(sh(t, "ip -6 -o addr show dev aether0 scope link | awk '{print $4}'"))
	if len(linkLocal) == 0 {
		t.Fatal("the bridge has no IPv6 address to test")
	}
	v6 := netip.MustParsePrefix(linkLocal[0]).Addr().String()

	// Everything forbidden below must be alive, or refusing it proves nothing.
	expectBody(t, "", "", mgmtAddr+":8001", "management")
	expectBody(t, "", "", "10.200.0.1:9000", "worker")
	expectBody(t, "", "", "["+v6+"%25aether0]:9000", "worker")
	expectBody(t, "", "", "10.200.0.12:8080", "neighbour")

	inside := func(target string) result {
		wait := ""
		if strings.HasPrefix(target, "[") {
			wait = "sleep 2; " // a new IPv6 address is unusable at first, which would hide a gap
		}
		return run(t, "--root", root, "--image", "box", "--publish", "22001:8080",
			"sh", "-c", wait+"tool net-tool get '' '"+target+"'")
	}
	if got := inside(database); got.stdout != "management" {
		t.Errorf("the database is unreachable: %+v", got)
	}
	for name, target := range map[string]string{
		"raft-kv API":          mgmtAddr + ":8001",
		"worker, bridge side":  "10.200.0.1:9000",
		"worker, private side": workerAddr + ":9000",
		"worker over IPv6":     "[" + v6 + "%25eth0]:9000",
		"neighbour directly":   "10.200.0.12:8080",
		"neighbour's port":     workerAddr + ":22002",
	} {
		if got := inside(target); got.code == 0 {
			t.Errorf("%s: got %q, want no access", name, got.stdout)
		}
	}
}

// A replacement gets the same IP. With another instance running, the bridge
// stays up and the worker keeps what it remembers about the old one.
func TestReplacementIsReachableAtOnce(t *testing.T) {
	root := newLab(t)
	bridgeMAC := read(t, "/sys/class/net/aether0/address")
	neighbour := startInstance(t, root, "neighbour", 22002)
	for _, name := range []string{"one", "two", "three"} {
		cmd := startInstance(t, root, name, 22001)
		expectBody(t, "", "", "10.200.0.11:8080", name)
		expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22001", name)
		cmd.Process.Kill()
		cmd.Wait()
	}
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22002", "neighbour")
	neighbour.Process.Kill()
	neighbour.Wait()
	if now := read(t, "/sys/class/net/aether0/address"); now != bridgeMAC {
		t.Errorf("the bridge's hardware address changed from %s to %s", bridgeMAC, now)
	}
}

func TestUnpublishedInstanceHasNoNetwork(t *testing.T) {
	root := newLab(t)
	got := run(t, "--root", root, "--image", "box", "sh", "-c", "grep -c : /proc/net/dev; tool net-tool get '' "+database)
	if !strings.HasPrefix(got.stdout, "1\n") || got.code == 0 {
		t.Errorf("got %+v, want only loopback and no database", got)
	}
}

func TestPortIsExclusiveAndReusable(t *testing.T) {
	root := newLab(t)
	first := startInstance(t, root, "first", 22001)
	got := run(t, "--root", root, "--image", "box", "--publish", "22001:8080", "sh", "-c", "echo ran")
	if got.code != 125 || !strings.Contains(got.stderr, "port 22001 is already in use") {
		t.Errorf("second user of the port: %+v", got)
	}
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22001", "first") // still connected

	// Killed without a chance to clean up, then the same port at once.
	first.Process.Kill()
	first.Wait()
	second := startInstance(t, root, "second", 22001)
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22001", "second")

	sh(t, "kill -9 "+childPID(t, second.Process.Pid)) // aether itself cleans up this time
	second.Wait()
	if _, err := os.Stat("/sys/class/net/aep22001"); err == nil {
		t.Error("the link was left behind")
	}
	if rules := sh(t, "nft list map inet aether ports"); strings.Contains(rules, "22001") {
		t.Errorf("the port entry was left behind: %s", rules)
	}
}

func TestPortVariableIsSet(t *testing.T) {
	root := newLab(t)
	if got := run(t, "--root", root, "--image", "box", "--publish", "22001:8080", "sh", "-c", "echo $PORT"); got.stdout != "8080" {
		t.Errorf("got %+v", got)
	}
}
