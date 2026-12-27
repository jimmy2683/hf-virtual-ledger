/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package vlbench

import (
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hyperledger/fabric/integration/nwo"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/tedsuo/ifrit"
	ginkgomon "github.com/tedsuo/ifrit/ginkgomon_v2"
)

// Distributed placement. With VL_DIST_HOSTS set, every orderer and peer runs on one
// of the listed machines, as its own process with that machine's CPUs, disk and
// clock, and listens on that machine's network address: nodes on different
// machines talk to each other directly over the network, and the clients (in this
// test process) reach every node directly too. Nothing is simulated or tunnelled;
// SSH only copies files, starts and stops the nodes, and reads their logs and CPU
// time.
//
//	VL_DIST_HOSTS         name=user@address;... the machines
//	VL_DIST_NODES_<name>  the node IDs placed there, comma-separated; a pattern such as
//	                      Org1.* matches every peer of Org1
//	VL_DIST_SSH_<name>    ssh options for it, for example the ControlPath of an open connection
//	VL_DIST_CPUS_<name>   optional CPU list (taskset) its nodes are confined to
//	VL_DIST_ORDERERS      orderers in the channel's Raft cluster (default 1)
//	VL_DIST_MIN_FREE_MB   a run is refused if a machine has less free disk (default 1500)
//	VL_DIST_WAL_SEGMENT_MB  the orderers' Raft WAL segment size (default etcd's 64 MB, each
//	                      preallocated: a machine running many orderers may lack the disk)
//
// Every node must be placed (this machine need not be reachable from the others).
// The network directory has the same absolute path on every machine, so the
// generated configuration works unchanged there; binaries must be static
// (CGO_ENABLED=0) to run on any of them.
type remoteHosts struct {
	hosts []*remoteHost
	byID  map[string]*remoteHost // node ID -> its machine, once prepared
}

type remoteHost struct {
	name     string
	target   string
	addr     string
	sshOpts  []string
	patterns []string
	cpus     string

	mu    sync.Mutex
	root  string
	procs map[string]*remoteProcess
	peers bool // whether any peer runs there
}

func remoteFromEnv() *remoteHosts {
	Expect(os.Getenv("VL_DIST_REMOTE")).To(BeEmpty(), "VL_DIST_REMOTE (one machine reached through forwarded ports) is replaced by VL_DIST_HOSTS")
	spec := os.Getenv("VL_DIST_HOSTS")
	if spec == "" {
		return nil
	}
	r := &remoteHosts{byID: map[string]*remoteHost{}}
	for entry := range strings.SplitSeq(spec, ";") {
		if entry = strings.TrimSpace(entry); entry == "" {
			continue
		}
		name, target, ok := strings.Cut(entry, "=")
		Expect(ok).To(BeTrue(), "VL_DIST_HOSTS entry %q is name=user@address", entry)
		_, addr, _ := strings.Cut(target, "@")
		if addr == "" {
			addr = target
		}
		h := &remoteHost{
			name: name, target: target, addr: addr, sshOpts: strings.Fields(os.Getenv("VL_DIST_SSH_" + name)),
			cpus: os.Getenv("VL_DIST_CPUS_" + name), procs: map[string]*remoteProcess{},
		}
		for n := range strings.SplitSeq(os.Getenv("VL_DIST_NODES_"+name), ",") {
			if n = strings.TrimSpace(n); n != "" {
				h.patterns = append(h.patterns, n)
			}
		}
		Expect(h.patterns).NotTo(BeEmpty(), "VL_DIST_NODES_%s names the nodes to run on %s", name, target)
		r.hosts = append(r.hosts, h)
	}
	Expect(r.hosts).NotTo(BeEmpty())
	return r
}

// ordererCount is the size of the channel's Raft orderer cluster
func ordererCount() int {
	n, err := strconv.Atoi(envOr("VL_DIST_ORDERERS", "1"))
	Expect(err).NotTo(HaveOccurred(), "VL_DIST_ORDERERS")
	Expect(n).To(BeNumerically(">=", 1))
	return n
}

// withOrderers gives config a Raft cluster of n orderers (orderer1 ... ordererN);
// one keeps the single "orderer"
func withOrderers(config *nwo.Config, n int) {
	if n == 1 {
		return
	}
	config.Orderers = nil
	var names []string
	for i := 1; i <= n; i++ {
		name := fmt.Sprintf("orderer%d", i)
		config.Orderers = append(config.Orderers, &nwo.Orderer{Name: name, Organization: "OrdererOrg"})
		names = append(names, name)
	}
	for _, p := range config.Profiles {
		if len(p.Orderers) > 0 {
			p.Orderers = names
		}
	}
}

// host returns the machine a node runs on, nil for this one
func (r *remoteHosts) host(id string) *remoteHost {
	if r == nil {
		return nil
	}
	return r.byID[id]
}

func (h *remoteHost) matches(id string) bool {
	for _, p := range h.patterns {
		if ok, _ := path.Match(p, id); ok {
			return true
		}
	}
	return false
}

func shq(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func (h *remoteHost) run(script string) (string, error) {
	args := append(append([]string{}, h.sshOpts...), h.target, script)
	out, err := exec.Command("ssh", args...).CombinedOutput()
	return string(out), err
}

func (h *remoteHost) must(script string) string {
	out, err := h.run(script)
	Expect(err).NotTo(HaveOccurred(), "on %s: %s\n%s", h.target, script, out)
	return out
}

func (h *remoteHost) rsync(src, dst string, excludes ...string) {
	args := []string{"-a", "-e", "ssh " + strings.Join(h.sshOpts, " ")}
	for _, e := range excludes {
		if strings.HasPrefix(e, "--") {
			args = append(args, e)
		} else {
			args = append(args, "--exclude", e)
		}
	}
	out, err := exec.Command("rsync", append(args, src, h.target+":"+dst)...).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "rsync %s to %s: %s", src, h.target, out)
}

// each runs f for every machine at once
func (r *remoteHosts) each(f func(h *remoteHost)) {
	var wg sync.WaitGroup
	for _, h := range r.hosts {
		wg.Add(1)
		go func() {
			defer GinkgoRecover()
			defer wg.Done()
			f(h)
		}()
	}
	wg.Wait()
}

// prepare places every node on its machine (its address goes into the generated
// configuration and certificates), and copies the binary chaincode builder into the
// network directory, pointing every peer at that copy; call it before the
// configuration is generated
func (r *remoteHosts) prepare(network *nwo.Network) {
	network.Hosts = map[string]string{}
	var ids []string
	for _, o := range network.Orderers {
		ids = append(ids, o.ID())
	}
	for _, p := range network.Peers {
		ids = append(ids, p.ID())
	}
	for _, id := range ids {
		for _, h := range r.hosts {
			if h.matches(id) {
				r.byID[id] = h
				network.Hosts[id] = h.addr
				break
			}
		}
		Expect(r.byID).To(HaveKey(id), "no machine in VL_DIST_HOSTS runs %s", id)
	}
	for _, p := range network.Peers {
		r.byID[p.ID()].peers = true
	}
	for _, h := range r.hosts {
		h.root = network.RootDir
	}
	Expect(network.ExternalBuilders).NotTo(BeEmpty())
	dst := filepath.Join(network.RootDir, "builders", "binary")
	Expect(os.MkdirAll(filepath.Dir(dst), 0o755)).To(Succeed())
	out, err := exec.Command("cp", "-a", network.ExternalBuilders[0].Path, dst).CombinedOutput()
	Expect(err).NotTo(HaveOccurred(), "%s", out)
	// the builder's scripts read JSON with jq, which not every machine has (nor can we
	// install it there); python3 reads it the same way
	scripts, err := filepath.Glob(filepath.Join(dst, "bin", "*"))
	Expect(err).NotTo(HaveOccurred())
	for _, s := range scripts {
		b, err := os.ReadFile(s)
		Expect(err).NotTo(HaveOccurred())
		text := strings.ReplaceAll(string(b), "jq -r ", "jqr ")
		text = strings.Replace(text, "set -euo pipefail\n", "set -euo pipefail\n\n"+
			`jqr() { python3 -c 'import json,sys; v=json.load(open(sys.argv[2])).get(sys.argv[1].lstrip(".")); print("null" if v is None else v)' "$1" "$2"; }`+"\n", 1)
		Expect(os.WriteFile(s, []byte(text), 0o755)).To(Succeed())
	}
	network.ExternalBuilders = network.ExternalBuilders[:1]
	network.ExternalBuilders[0].Path = dst
}

// confine makes every peer use its configured address rather than one detected
// from the machine's interfaces, and keeps the chaincode listener (otherwise on
// 0.0.0.0) on 127.0.0.1: the chaincode runs on the peer's machine (call after the
// configuration is generated)
func (r *remoteHosts) confine(network *nwo.Network) {
	for _, p := range network.Peers {
		core := network.ReadPeerConfig(p)
		core.Peer.AddressAutoDetect = false
		// the template's key is chaincodeListenAddress, which the configuration
		// struct does not map (its field is ChaincodeListenAddress): set that key
		// itself, or the file would hold both and the peer would read either
		if core.Peer.ExtraProperties == nil {
			core.Peer.ExtraProperties = map[string]any{}
		}
		core.Peer.ExtraProperties["chaincodeListenAddress"] = fmt.Sprintf("127.0.0.1:%d", network.PeerPort(p, nwo.ChaincodePort))
		core.Peer.ChaincodeListenAddress = ""
		network.WritePeerConfig(p, core)
	}
}

// ship copies the network directory, the node binaries and the chaincode binary to
// the same paths on every machine; it returns the path of the chaincode binary to
// package (a copy in the network directory, so that runs sharing a build server
// never remove each other's)
func (r *remoteHosts) ship(network *nwo.Network, chaincodeBinary string) string {
	bin := filepath.Join(network.RootDir, "bin")
	Expect(os.MkdirAll(bin, 0o755)).To(Succeed())
	cc := filepath.Join(network.RootDir, "chaincode", "bank")
	Expect(os.MkdirAll(filepath.Dir(cc), 0o755)).To(Succeed())
	// hard links where possible: the copies only need to exist until they are shipped
	for src, dst := range map[string]string{network.Components.Peer(): bin, network.Components.Orderer(): bin, chaincodeBinary: cc} {
		if err := exec.Command("cp", "-l", src, dst).Run(); err != nil {
			out, err := exec.Command("cp", src, dst).CombinedOutput()
			Expect(err).NotTo(HaveOccurred(), "%s", out)
		}
	}
	minFree, err := strconv.Atoi(envOr("VL_DIST_MIN_FREE_MB", "1500"))
	Expect(err).NotTo(HaveOccurred(), "VL_DIST_MIN_FREE_MB")
	r.each(func(h *remoteHost) {
		By("copying the network to " + h.target)
		free := strings.TrimSpace(h.must("mkdir -p " + shq(network.RootDir) + " && df -Pm " + shq(network.RootDir) + " | awk 'NR==2 {print $4}'"))
		mb, err := strconv.Atoi(free)
		Expect(err).NotTo(HaveOccurred(), "free disk on %s: %q", h.target, free)
		Expect(mb).To(BeNumerically(">=", minFree), "free disk on %s (MB)", h.target)
		var excludes []string
		if !h.peers {
			excludes = []string{"/bin/peer", "/builders", "/chaincode"}
		}
		// one shared copy of the binaries per machine, hard-linked into each run's directory
		shared := filepath.Join(filepath.Dir(network.RootDir), ".shared")
		h.must("mkdir -p " + shq(shared))
		if h.peers {
			h.rsync(filepath.Join(network.RootDir, "bin")+"/", filepath.Join(shared, "bin")+"/")
			h.rsync(filepath.Join(network.RootDir, "chaincode")+"/", filepath.Join(shared, "chaincode")+"/")
		} else {
			h.rsync(filepath.Join(network.RootDir, "bin", "orderer"), filepath.Join(shared, "bin")+"/")
		}
		h.rsync(network.RootDir+"/", network.RootDir+"/", append(excludes, "--link-dest="+shared)...)
	})
	return cc
}

// start runs a node's command on its machine and waits for startCheck in its log
func (h *remoteHost) start(id string, cmd *exec.Cmd, startCheck string) ifrit.Process {
	var env []string
	cfg := ""
	for _, e := range cmd.Env {
		if strings.HasPrefix(e, "FABRIC_") || strings.HasPrefix(e, "CORE_") || strings.HasPrefix(e, "ORDERER_") {
			env = append(env, shq(e))
		}
		if v, ok := strings.CutPrefix(e, "FABRIC_CFG_PATH="); ok {
			cfg = filepath.Base(v)
		}
	}
	if mb := os.Getenv("VL_DIST_WAL_SEGMENT_MB"); mb != "" {
		// the orderers' Raft WAL segment size (FABRIC_ETCDRAFT_WAL_SEGMENT_MB), the same for every node
		env = append(env, shq("FABRIC_ETCDRAFT_WAL_SEGMENT_MB="+mb))
	}
	args := make([]string, 0, len(cmd.Args))
	for _, a := range cmd.Args[1:] {
		args = append(args, shq(a))
	}
	dir := cmd.Dir
	if dir == "" {
		dir = h.root
	}
	log := filepath.Join(h.root, "remote-logs", id+".log")
	pin := ""
	if h.cpus != "" {
		pin = "taskset -c " + h.cpus + " "
	}
	bin := filepath.Join(h.root, "bin", filepath.Base(cmd.Path))
	script := fmt.Sprintf("mkdir -p %s && cd %s && { env -i HOME=\"$HOME\" PATH=/usr/local/bin:/usr/bin:/bin %s setsid %s%s %s > %s 2>&1 < /dev/null & echo $!; }",
		shq(filepath.Dir(log)), shq(dir), strings.Join(env, " "), pin, shq(bin), strings.Join(args, " "), shq(log))
	pid := strings.TrimSpace(h.must(script))
	_, err := strconv.Atoi(pid)
	Expect(err).NotTo(HaveOccurred(), "pid of %s: %q", id, pid)
	p := &remoteProcess{h: h, id: id, pid: pid, log: log, cfg: cfg, ready: make(chan struct{}), done: make(chan error, 1)}
	h.mu.Lock()
	h.procs[id] = p
	h.mu.Unlock()
	Eventually(func() int { return h.count(id, startCheck) }, 90*time.Second, 500*time.Millisecond).
		Should(BeNumerically(">", 0), "%s started on %s", id, h.target)
	close(p.ready)
	go p.watch()
	return p
}

// count returns how many lines of a node's log match the extended regular expression re
func (h *remoteHost) count(id, re string) int {
	h.mu.Lock()
	p := h.procs[id]
	h.mu.Unlock()
	if p == nil {
		return 0
	}
	out, _ := h.run("grep -E -c " + shq(re) + " " + shq(p.log) + " 2>/dev/null; true")
	n, _ := strconv.Atoi(strings.TrimSpace(out))
	return n
}

// cpu returns the CPU seconds of the nodes on this machine, keyed as nodeCPU keys local ones
func (h *remoteHost) cpu() map[string]float64 {
	out := map[string]float64{}
	h.mu.Lock()
	var pids, keys []string
	for _, p := range h.procs {
		pids, keys = append(pids, p.pid), append(keys, p.cfg)
	}
	h.mu.Unlock()
	if len(pids) == 0 {
		return out
	}
	script := "for p in " + strings.Join(pids, " ") + "; do s=$(cat /proc/$p/stat 2>/dev/null) || { echo $p -; continue; }; echo $p ${s##*) }; done"
	text, err := h.run(script)
	if err != nil {
		return out
	}
	byPid := map[string]string{}
	for i, p := range pids {
		byPid[p] = keys[i]
	}
	for line := range strings.SplitSeq(strings.TrimSpace(text), "\n") {
		f := strings.Fields(line)
		if len(f) < 14 {
			continue
		}
		// after the pid: the fields that follow the command, state first: utime 12th, stime 13th
		u, _ := strconv.ParseFloat(f[12], 64)
		s, _ := strconv.ParseFloat(f[13], 64)
		out[byPid[f[0]]] += (u + s) / 100
	}
	return out
}

// teardown keeps the nodes' logs (VL_DIST_KEEP_LOGS/<machine>), stops whatever this
// run started there and removes its copy
func (h *remoteHost) teardown() {
	if h.root == "" {
		return
	}
	if dst := os.Getenv("VL_DIST_KEEP_LOGS"); dst != "" {
		dst = filepath.Join(dst, h.name)
		ssh := "ssh " + strings.Join(h.sshOpts, " ")
		_ = os.MkdirAll(dst, 0o755)
		_ = exec.Command("rsync", "-a", "-e", ssh, h.target+":"+filepath.Join(h.root, "remote-logs")+"/", dst+"/").Run()
	}
	// "[/]..." matches this run's directory without matching this command's own shell
	pattern := "[" + h.root[:1] + "]" + h.root[1:] + "/"
	// in their own commands: one that names the directory would match the pattern
	_, _ = h.run("pkill -KILL -f " + shq(pattern) + "; sleep 1")
	_, _ = h.run("rm -rf " + shq(h.root))
}

func (r *remoteHosts) teardown() {
	if r == nil {
		return
	}
	r.each(func(h *remoteHost) { h.teardown() })
}

// remoteProcess is a node running on another machine, as an ifrit.Process
type remoteProcess struct {
	h     *remoteHost
	id    string
	pid   string
	log   string
	cfg   string
	ready chan struct{}
	done  chan error
	once  sync.Once
}

func (p *remoteProcess) Ready() <-chan struct{} { return p.ready }
func (p *remoteProcess) Wait() <-chan error     { return p.done }

func (p *remoteProcess) Signal(sig os.Signal) {
	name := "TERM"
	if sig == syscall.SIGKILL {
		name = "KILL"
	}
	_, _ = p.h.run("kill -" + name + " " + p.pid)
}

// watch reports the process's exit
func (p *remoteProcess) watch() {
	for {
		out, err := p.h.run("kill -0 " + p.pid + " 2>/dev/null && echo alive || echo gone")
		if err == nil && strings.Contains(out, "gone") {
			p.once.Do(func() { p.done <- nil })
			return
		}
		time.Sleep(2 * time.Second)
	}
}

// netNodes are the running orderers and peers of a network, here or on other machines
type netNodes struct {
	network  *nwo.Network
	remote   *remoteHosts
	orderers map[string]ifrit.Process
	peers    map[string]ifrit.Process
	runners  map[string]*ginkgomon.Runner // the local nodes'
}

// newNetNodes returns the (not yet started) nodes of network; a suite keeps it before
// starting them, so that its AfterEach stops whatever started even if starting failed
func newNetNodes(network *nwo.Network, remote *remoteHosts) *netNodes {
	return &netNodes{network: network, remote: remote, orderers: map[string]ifrit.Process{}, peers: map[string]ifrit.Process{}, runners: map[string]*ginkgomon.Runner{}}
}

// startNetwork starts every orderer and peer where it is placed and joins them to
// channel: the orderers' Raft cluster first, then the peers; nodes on other machines
// start at the same time
func startNetwork(n *netNodes, channel string) *netNodes {
	network, remote := n.network, n.remote
	var mu sync.Mutex
	startRemote := func(id string, cmd *exec.Cmd, check string, into map[string]ifrit.Process, wg *sync.WaitGroup) {
		h := remote.host(id)
		wg.Add(1)
		go func() {
			defer GinkgoRecover()
			defer wg.Done()
			p := h.start(id, cmd, check)
			mu.Lock()
			into[id] = p
			mu.Unlock()
		}()
	}
	var wg sync.WaitGroup
	for _, o := range network.Orderers {
		if remote.host(o.ID()) != nil {
			startRemote(o.ID(), network.OrdererRunner(o).Command, "Beginning to serve requests", n.orderers, &wg)
			continue
		}
		r := network.OrdererRunner(o)
		p := ifrit.Invoke(r)
		Eventually(p.Ready(), network.EventuallyTimeout).Should(BeClosed())
		n.orderers[o.ID()], n.runners[o.ID()] = p, r
	}
	wg.Wait()
	for _, peer := range network.Peers {
		if remote.host(peer.ID()) != nil {
			startRemote(peer.ID(), network.PeerRunner(peer).Command, `Started peer with ID=.*, .*, address=`, n.peers, &wg)
			continue
		}
		r := network.PeerRunner(peer)
		p := ifrit.Invoke(r)
		Eventually(p.Ready(), network.EventuallyTimeout).Should(BeClosed())
		n.peers[peer.ID()], n.runners[peer.ID()] = p, r
	}
	wg.Wait()
	nwo.JoinOrderersAppChannelCluster(network, channel, network.Orderers...)
	By("waiting for the orderers' raft leader on channel " + channel)
	Eventually(func() int {
		c := 0
		for _, o := range network.Orderers {
			c += n.count(o.ID(), "Raft leader changed: 0 -> ")
		}
		return c
	}, network.EventuallyTimeout, 500*time.Millisecond).Should(BeNumerically(">=", 1))
	network.JoinChannel(channel, network.Orderers[0], network.PeersWithChannel(channel)...)
	return n
}

// count returns how many lines of a node's log match the regular expression re
func (n *netNodes) count(id, re string) int {
	if r := n.runners[id]; r != nil {
		return len(regexp.MustCompile(re).FindAllIndex(r.Err().Contents(), -1))
	}
	if h := n.remote.host(id); h != nil {
		return h.count(id, re)
	}
	return 0
}

// cpu is nodeCPU over every machine
func (n *netNodes) cpu() map[string]float64 {
	m := nodeCPU(n.network.RootDir)
	if n.remote == nil {
		return m
	}
	var mu sync.Mutex
	n.remote.each(func(h *remoteHost) {
		c := h.cpu()
		mu.Lock()
		for k, v := range c {
			m[k] += v
		}
		mu.Unlock()
	})
	return m
}

// stop stops the peers, then the orderers, then tears down the other machines' side;
// it also cleans up after a start that failed part way
func (n *netNodes) stop() {
	if n == nil {
		return
	}
	for _, group := range []map[string]ifrit.Process{n.peers, n.orderers} {
		for _, p := range group {
			p.Signal(syscall.SIGTERM)
		}
		for _, p := range group {
			Eventually(p.Wait(), n.network.EventuallyTimeout).Should(Receive())
		}
	}
	n.remote.teardown()
}

// placement records where the nodes ran, for the results
type placement struct {
	Hosts      map[string][]string `json:"hosts,omitempty"` // machine address -> the nodes on it
	LocalNodes []string            `json:"local_nodes,omitempty"`
	Orderers   int                 `json:"orderers"`
	CPUs       map[string]string   `json:"cpus,omitempty"` // machine address -> the CPUs its nodes were confined to
}

func placementOf(network *nwo.Network, remote *remoteHosts) *placement {
	p := &placement{Orderers: len(network.Orderers)}
	var ids []string
	for _, o := range network.Orderers {
		ids = append(ids, o.ID())
	}
	for _, peer := range network.Peers {
		ids = append(ids, peer.ID())
	}
	for _, id := range ids {
		if h := remote.host(id); h != nil {
			if p.Hosts == nil {
				p.Hosts, p.CPUs = map[string][]string{}, map[string]string{}
			}
			p.Hosts[h.addr] = append(p.Hosts[h.addr], id)
			if h.cpus != "" {
				p.CPUs[h.addr] = h.cpus
			}
		} else {
			p.LocalNodes = append(p.LocalNodes, id)
		}
	}
	for _, v := range p.Hosts {
		sort.Strings(v)
	}
	return p
}

// waitConverged waits until every one of peers has committed as many blocks as the
// furthest of them. A client learns that its transaction committed from one peer (its
// gateway); with the peers on different machines, another may commit the same block a
// moment later, so the balances are compared only once every peer has reached the
// highest height (a peer that never gets there fails the check here).
func waitConverged(network *nwo.Network, peers []*nwo.Peer, channel string) {
	height := 0
	for _, p := range peers {
		height = max(height, nwo.GetLedgerHeight(network, p, channel))
	}
	for _, p := range peers {
		Eventually(func() int { return nwo.GetLedgerHeight(network, p, channel) }, network.EventuallyTimeout, 200*time.Millisecond).
			Should(BeNumerically(">=", height), "%s reaches height %d", p.ID(), height)
	}
}
