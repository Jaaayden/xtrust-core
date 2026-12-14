package atrust

import (
	"context"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mythologyli/zju-connect/internal/health"
	"github.com/mythologyli/zju-connect/internal/ping"
)

func TestParseResourceSeparatesWANAndLANNodes(t *testing.T) {
	client := NewClient(ClientOptions{})
	client.serverAddress = "vpn.example.com"
	resource := []byte(`{
		"data": {
			"appList": {
				"data": {
					"config": {
						"nodeGroupConf": {
							"majorNodeGroup": {"id": "group"},
							"nodeGroupList": [{
								"id": "group",
								"addressInfo": [
									{"address": "wan.example.com:441", "type": "wan"},
									{"address": "lan.example.com:441", "type": "lan"}
								]
							}]
						}
					}
				}
			}
		}
	}`)

	if err := client.parseResource(resource); err != nil {
		t.Fatalf("parseResource() error = %v", err)
	}
	if got, want := client.NodeGroups["group"].WAN, []string{"wan.example.com:441"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("WAN nodes = %v, want %v", got, want)
	}
	if got, want := client.NodeGroups["group"].LAN, []string{"lan.example.com:441"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("LAN nodes = %v, want %v", got, want)
	}
}

func TestNodeProbeScoreAcceptsPartialReachabilityWithLossPenalty(t *testing.T) {
	target := &ping.Target{Counter: 3, Timeout: time.Second}
	partial := &ping.Result{Counter: 3, SuccessCounter: 2, TotalDuration: 40 * time.Millisecond, Target: target}
	stable := &ping.Result{Counter: 3, SuccessCounter: 3, TotalDuration: 150 * time.Millisecond, Target: target}
	partialScore, reachable := nodeProbeScore(partial)
	if !reachable {
		t.Fatal("partially reachable node was rejected")
	}
	stableScore, reachable := nodeProbeScore(stable)
	if !reachable {
		t.Fatal("stable node was rejected")
	}
	if partialScore <= stableScore {
		t.Fatalf("partial score %s should be worse than stable score %s", partialScore, stableScore)
	}
	if _, reachable := nodeProbeScore(&ping.Result{Counter: 3, Target: target}); reachable {
		t.Fatal("unreachable node was accepted")
	}
}

func TestSelectBestNodesPrefersReachableWAN(t *testing.T) {
	nodeGroups := map[string]NodeGroup{
		"group": {
			WAN: []string{"wan-a:441", "wan-b:441"},
			LAN: []string{"lan-a:441"},
		},
	}
	wanNodeGroups := map[string][]string{"group": {"wan-a:441", "wan-b:441"}}
	var probed []map[string][]string

	got := selectBestNodes(nodeGroups, func(nodeGroups map[string][]string) map[string]string {
		probed = append(probed, nodeGroups)
		return map[string]string{"group": "wan-b:441"}
	})

	if got["group"] != "wan-b:441" {
		t.Fatalf("selected node = %q, want reachable WAN node", got["group"])
	}
	if len(probed) != 1 || !reflect.DeepEqual(probed[0], wanNodeGroups) {
		t.Fatalf("probed node groups = %v, want only WAN nodes", probed)
	}
}

func TestSelectBestNodesFallsBackToLANWhenWANUnreachable(t *testing.T) {
	nodeGroups := map[string]NodeGroup{
		"group": {
			WAN: []string{"wan-a:441"},
			LAN: []string{"lan-a:441", "lan-b:441"},
		},
	}
	wanNodeGroups := map[string][]string{"group": {"wan-a:441"}}
	lanNodeGroups := map[string][]string{"group": {"lan-a:441", "lan-b:441"}}
	var probed []map[string][]string

	got := selectBestNodes(nodeGroups, func(nodeGroups map[string][]string) map[string]string {
		probed = append(probed, nodeGroups)
		if reflect.DeepEqual(nodeGroups, lanNodeGroups) {
			return map[string]string{"group": "lan-b:441"}
		}
		return map[string]string{}
	})

	if got["group"] != "lan-b:441" {
		t.Fatalf("selected node = %q, want reachable LAN node", got["group"])
	}
	wantProbed := []map[string][]string{wanNodeGroups, lanNodeGroups}
	if !reflect.DeepEqual(probed, wantProbed) {
		t.Fatalf("probed node groups = %v, want %v", probed, wantProbed)
	}
}

func TestSelectBestNodesOmitsGroupWhenNoNodeReachable(t *testing.T) {
	got := selectBestNodes(
		map[string]NodeGroup{
			"group": {
				WAN: []string{"wan-a:441"},
				LAN: []string{"lan-a:441"},
			},
		},
		func(map[string][]string) map[string]string {
			return map[string]string{}
		},
	)

	if _, ok := got["group"]; ok {
		t.Fatalf("selected unreachable node %q", got["group"])
	}
}

func TestMergeNodeProbeResultsPreservesPreviousNodeOnEmptyProbe(t *testing.T) {
	prevBest := map[string]string{"g1": "117.144.94.228:441"}
	prevRanked := map[string][]string{"g1": {"117.144.94.228:441", "114.94.63.228:441"}}

	mergedBest, mergedRanked, preserved := mergeNodeProbeResults(
		prevBest,
		map[string]string{},
		prevRanked,
		map[string][]string{},
	)

	if mergedBest["g1"] != "117.144.94.228:441" {
		t.Fatalf("mergedBest[g1] = %q, want preserved previous node", mergedBest["g1"])
	}
	if !reflect.DeepEqual(mergedRanked["g1"], prevRanked["g1"]) {
		t.Fatalf("mergedRanked[g1] = %v, want %v", mergedRanked["g1"], prevRanked["g1"])
	}
	if !reflect.DeepEqual(preserved, []string{"g1"}) {
		t.Fatalf("preserved = %v, want [g1]", preserved)
	}
}

func TestMergeNodeProbeResultsUpdatesReachableAndPreservesFailedGroup(t *testing.T) {
	prevBest := map[string]string{"g1": "old-g1:441", "g2": "old-g2:441"}
	prevRanked := map[string][]string{"g1": {"old-g1:441"}, "g2": {"old-g2:441"}}

	mergedBest, mergedRanked, preserved := mergeNodeProbeResults(
		prevBest,
		map[string]string{"g1": "new-g1:441"},
		prevRanked,
		map[string][]string{"g1": {"new-g1:441", "backup-g1:441"}},
	)

	if mergedBest["g1"] != "new-g1:441" || mergedBest["g2"] != "old-g2:441" {
		t.Fatalf("mergedBest = %v", mergedBest)
	}
	if !reflect.DeepEqual(mergedRanked["g1"], []string{"new-g1:441", "backup-g1:441"}) {
		t.Fatalf("mergedRanked[g1] = %v", mergedRanked["g1"])
	}
	if !reflect.DeepEqual(preserved, []string{"g2"}) {
		t.Fatalf("preserved = %v, want [g2]", preserved)
	}
}

func TestCandidateNodesForGroupOrdersRankedAndFallsBackToMajor(t *testing.T) {
	c := NewClient(ClientOptions{})
	defer c.Close()
	c.MajorNodeGroup = "major"
	c.BestNodes = map[string]string{
		"sub":   "node-a:441",
		"major": "node-c:441",
	}
	c.RankedNodes = map[string][]string{
		"sub":   {"node-a:441", "node-b:441"},
		"major": {"node-c:441", "node-b:441"},
	}

	got := c.candidateNodesForGroup("sub")
	want := []string{"node-a:441", "node-b:441", "node-c:441"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("candidateNodesForGroup = %v, want %v", got, want)
	}
}

func TestUpdateBestNodesUsesRetryBackoffOnFailureAndRecovers(t *testing.T) {
	c := NewClient(ClientOptions{})
	defer c.Close()
	tr := health.NewTracker(health.DefaultFailureThreshold, nil)
	tr.MarkStarted()
	c.healthTracker = tr
	c.MajorNodeGroup = "g1"
	c.NodeGroups = map[string]NodeGroup{
		"g1": {WAN: []string{"wan-1:441"}},
	}
	c.BestNodes = map[string]string{"g1": "wan-1:441"}
	c.RankedNodes = map[string][]string{"g1": {"wan-1:441"}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var probes atomic.Int32
	recovered := make(chan struct{})
	go c.updateBestNodesLoop(
		ctx,
		300*time.Millisecond,
		15*time.Millisecond,
		40*time.Millisecond,
		func(context.Context) (map[string]string, map[string][]string, map[string]time.Duration) {
			n := probes.Add(1)
			if n == 1 {
				// Simulate transient full probe failure: must preserve wan-1:441 and retry quickly!
				return map[string]string{}, map[string][]string{}, map[string]time.Duration{}
			}
			select {
			case <-recovered:
			default:
				close(recovered)
			}
			return map[string]string{"g1": "wan-2:441"},
				map[string][]string{"g1": {"wan-2:441"}},
				map[string]time.Duration{"g1": 50 * time.Millisecond}
		},
	)

	// Trigger immediate probe rather than waiting 300ms.
	c.TriggerNodeReprobe()

	select {
	case <-recovered:
	case <-time.After(250 * time.Millisecond):
		t.Fatal("expected quick backoff retry after failed probe")
	}

	// Wait briefly for state update.
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		c.BestNodesRWMutex.RLock()
		node := c.BestNodes["g1"]
		c.BestNodesRWMutex.RUnlock()
		if node == "wan-2:441" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	c.BestNodesRWMutex.RLock()
	got := c.BestNodes["g1"]
	c.BestNodesRWMutex.RUnlock()
	if got != "wan-2:441" {
		t.Fatalf("BestNodes[g1] = %q, want wan-2:441", got)
	}
	if !tr.IsHealthy() {
		t.Fatal("health tracker should remain healthy while node was preserved and recovered")
	}
}
