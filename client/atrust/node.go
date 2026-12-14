package atrust

import (
	"context"
	"io"
	"net"
	"sort"
	"strconv"
	"time"

	"github.com/mythologyli/zju-connect/client"
	"github.com/mythologyli/zju-connect/internal/event"
	"github.com/mythologyli/zju-connect/internal/ping"
	"github.com/mythologyli/zju-connect/log"
)

const (
	pingNum                 = 3
	defaultNodeProbeTimeout = 2500 * time.Millisecond
	nodeProbeRetryInitial   = 15 * time.Second
	nodeProbeRetryMax       = 60 * time.Second
	reprobeCooldown         = 10 * time.Second
)

type NodeGroup struct {
	WAN []string
	LAN []string
}

type nodeGroupsProbeFunc func(map[string][]string) map[string]string

type nodeGroupsRankedProbeFunc func(map[string][]string) (best map[string]string, ranked map[string][]string, scores map[string]time.Duration)

type scoredNode struct {
	addr  string
	score time.Duration
}

func getBestNodes(ctx context.Context, nodeGroups map[string]NodeGroup, dialContext client.DialContextFunc, keyLogWriter io.Writer) map[string]string {
	best, _, _ := getBestNodesWithRanking(ctx, nodeGroups, dialContext, keyLogWriter, defaultNodeProbeTimeout)
	return best
}

func getBestNodesWithRanking(
	ctx context.Context,
	nodeGroups map[string]NodeGroup,
	dialContext client.DialContextFunc,
	keyLogWriter io.Writer,
	probeTimeout time.Duration,
) (map[string]string, map[string][]string, map[string]time.Duration) {
	if probeTimeout <= 0 {
		probeTimeout = defaultNodeProbeTimeout
	}
	return selectRankedNodes(nodeGroups, func(groups map[string][]string) (map[string]string, map[string][]string, map[string]time.Duration) {
		return getRankedReachableNodes(ctx, groups, dialContext, keyLogWriter, probeTimeout)
	})
}

func selectBestNodes(nodeGroups map[string]NodeGroup, probe nodeGroupsProbeFunc) map[string]string {
	wanNodeGroups := make(map[string][]string, len(nodeGroups))
	for group, nodes := range nodeGroups {
		wanNodeGroups[group] = nodes.WAN
	}
	bestNodes := probe(wanNodeGroups)

	fallbackNodeGroups := make(map[string][]string)
	for group, nodes := range nodeGroups {
		if bestNodes[group] == "" && len(nodes.LAN) > 0 {
			fallbackNodeGroups[group] = nodes.LAN
		}
	}

	if len(fallbackNodeGroups) == 0 {
		return bestNodes
	}
	for group, node := range probe(fallbackNodeGroups) {
		bestNodes[group] = node
	}
	return bestNodes
}

func selectRankedNodes(
	nodeGroups map[string]NodeGroup,
	probe nodeGroupsRankedProbeFunc,
) (map[string]string, map[string][]string, map[string]time.Duration) {
	wanNodeGroups := make(map[string][]string, len(nodeGroups))
	for group, nodes := range nodeGroups {
		wanNodeGroups[group] = nodes.WAN
	}
	bestNodes, rankedNodes, bestScores := probe(wanNodeGroups)
	if bestNodes == nil {
		bestNodes = make(map[string]string)
	}
	if rankedNodes == nil {
		rankedNodes = make(map[string][]string)
	}
	if bestScores == nil {
		bestScores = make(map[string]time.Duration)
	}

	fallbackNodeGroups := make(map[string][]string)
	for group, nodes := range nodeGroups {
		if bestNodes[group] == "" && len(nodes.LAN) > 0 {
			fallbackNodeGroups[group] = nodes.LAN
		}
	}
	if len(fallbackNodeGroups) == 0 {
		return bestNodes, rankedNodes, bestScores
	}

	fbBest, fbRanked, fbScores := probe(fallbackNodeGroups)
	for group, node := range fbBest {
		if node != "" {
			bestNodes[group] = node
		}
	}
	for group, nodes := range fbRanked {
		if len(nodes) > 0 {
			rankedNodes[group] = nodes
		}
	}
	for group, score := range fbScores {
		bestScores[group] = score
	}
	return bestNodes, rankedNodes, bestScores
}

func getRankedReachableNodes(
	ctx context.Context,
	nodeGroups map[string][]string,
	dialContext client.DialContextFunc,
	keyLogWriter io.Writer,
	probeTimeout time.Duration,
) (map[string]string, map[string][]string, map[string]time.Duration) {
	bestNodes := make(map[string]string)
	rankedNodes := make(map[string][]string)
	bestScores := make(map[string]time.Duration)

	for group, nodes := range nodeGroups {
		if len(nodes) == 0 {
			continue
		}

		type probeEntry struct {
			addr   string
			tcping *ping.TCPing
		}
		entries := make([]probeEntry, 0, len(nodes))
		chList := make([]<-chan struct{}, 0, len(nodes))

		for _, node := range nodes {
			host, portStr, err := net.SplitHostPort(node)
			if err != nil {
				continue
			}
			port, err := strconv.Atoi(portStr)
			if err != nil {
				continue
			}

			tcping := ping.NewTCPing()
			tcping.SetDialContext(dialContext)
			tcping.SetKeyLogWriter(keyLogWriter)
			target := ping.Target{
				Protocol: ping.TCP,
				Host:     host,
				Port:     port,
				Counter:  pingNum,
				Interval: 500 * time.Millisecond,
				Timeout:  probeTimeout,
			}
			tcping.SetTarget(&target)

			entries = append(entries, probeEntry{addr: node, tcping: tcping})
			chList = append(chList, tcping.StartWithContext(ctx))
		}

		for _, ch := range chList {
			<-ch
		}

		var candidates []scoredNode
		for _, entry := range entries {
			result := entry.tcping.Result()
			score, reachable := nodeProbeScore(result)
			if reachable {
				candidates = append(candidates, scoredNode{addr: entry.addr, score: score})
			}
		}

		if len(candidates) == 0 {
			continue
		}

		sort.SliceStable(candidates, func(i, j int) bool {
			return candidates[i].score < candidates[j].score
		})

		ordered := make([]string, len(candidates))
		for i, c := range candidates {
			ordered[i] = c.addr
		}
		rankedNodes[group] = ordered
		bestNodes[group] = candidates[0].addr
		bestScores[group] = candidates[0].score
		log.Printf("Best node in group %s: %s with quality score %d ms", group, candidates[0].addr, candidates[0].score.Milliseconds())
	}

	return bestNodes, rankedNodes, bestScores
}

func nodeProbeScore(result *ping.Result) (time.Duration, bool) {
	if result == nil || result.SuccessCounter == 0 {
		return 0, false
	}
	penalty := time.Second
	if result.Target != nil && result.Target.Timeout > 0 {
		penalty = result.Target.Timeout
	}
	return result.Avg() + time.Duration(result.Failed())*penalty, true
}

func mergeNodeProbeResults(
	prevBest, probedBest map[string]string,
	prevRanked, probedRanked map[string][]string,
) (map[string]string, map[string][]string, []string) {
	mergedBest := make(map[string]string, len(prevBest)+len(probedBest))
	mergedRanked := make(map[string][]string, len(prevRanked)+len(probedRanked))
	var preservedGroups []string

	for group, node := range probedBest {
		if node == "" {
			continue
		}
		mergedBest[group] = node
		if ranked := probedRanked[group]; len(ranked) > 0 {
			mergedRanked[group] = append([]string(nil), ranked...)
		} else {
			mergedRanked[group] = []string{node}
		}
	}

	for group, prevNode := range prevBest {
		if prevNode == "" {
			continue
		}
		if mergedBest[group] != "" {
			continue
		}
		mergedBest[group] = prevNode
		if ranked := prevRanked[group]; len(ranked) > 0 {
			mergedRanked[group] = append([]string(nil), ranked...)
		} else {
			mergedRanked[group] = []string{prevNode}
		}
		preservedGroups = append(preservedGroups, group)
	}

	sort.Strings(preservedGroups)
	return mergedBest, mergedRanked, preservedGroups
}

func (c *Client) TriggerNodeReprobe() {
	if c == nil || c.probeNowCh == nil {
		return
	}
	now := time.Now()
	c.reprobeMu.Lock()
	if !c.lastReprobeAt.IsZero() && now.Sub(c.lastReprobeAt) < reprobeCooldown {
		c.reprobeMu.Unlock()
		return
	}
	c.lastReprobeAt = now
	c.reprobeMu.Unlock()

	select {
	case c.probeNowCh <- struct{}{}:
	default:
	}
}

func (c *Client) HasAvailableNodes() bool {
	c.BestNodesRWMutex.RLock()
	defer c.BestNodesRWMutex.RUnlock()
	for _, node := range c.BestNodes {
		if node != "" {
			return true
		}
	}
	return false
}

func (c *Client) candidateNodesForGroup(nodeGroupID string) []string {
	c.BestNodesRWMutex.RLock()
	defer c.BestNodesRWMutex.RUnlock()

	seen := make(map[string]struct{}, 4)
	var candidates []string
	appendUnique := func(addr string) {
		if addr == "" {
			return
		}
		if _, ok := seen[addr]; ok {
			return
		}
		seen[addr] = struct{}{}
		candidates = append(candidates, addr)
	}

	for _, addr := range c.RankedNodes[nodeGroupID] {
		appendUnique(addr)
	}
	appendUnique(c.BestNodes[nodeGroupID])
	if c.MajorNodeGroup != "" && c.MajorNodeGroup != nodeGroupID {
		for _, addr := range c.RankedNodes[c.MajorNodeGroup] {
			appendUnique(addr)
		}
		appendUnique(c.BestNodes[c.MajorNodeGroup])
	}
	return candidates
}

func (c *Client) updateBestNodes(ctx context.Context, interval time.Duration) {
	c.updateBestNodesLoop(
		ctx,
		interval,
		nodeProbeRetryInitial,
		nodeProbeRetryMax,
		func(probeCtx context.Context) (map[string]string, map[string][]string, map[string]time.Duration) {
			return getBestNodesWithRanking(probeCtx, c.NodeGroups, c.underlayDialer.DialContext, c.tlsKeyLogWriter, c.nodeProbeTimeout)
		},
	)
}

func (c *Client) updateBestNodesLoop(
	ctx context.Context,
	interval time.Duration,
	retryInitial time.Duration,
	retryMax time.Duration,
	probe func(context.Context) (map[string]string, map[string][]string, map[string]time.Duration),
) {
	if interval <= 0 {
		return
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()

	retryDelay := retryInitial
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-c.probeNowCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}

		probedBest, probedRanked, probedScores := probe(ctx)
		if ctx.Err() != nil {
			return
		}

		c.BestNodesRWMutex.Lock()
		mergedBest, mergedRanked, preservedGroups := mergeNodeProbeResults(c.BestNodes, probedBest, c.RankedNodes, probedRanked)
		c.BestNodes = mergedBest
		c.RankedNodes = mergedRanked
		c.BestNodesRWMutex.Unlock()

		for _, group := range preservedGroups {
			node := mergedBest[group]
			log.Printf("Node probe found no reachable node for group %s; keeping previous node %s", group, node)
			event.EmitNodeSelected(group, node, -1, true)
		}
		for group, node := range probedBest {
			if node == "" {
				continue
			}
			scoreMS := int64(-1)
			if sc, ok := probedScores[group]; ok {
				scoreMS = sc.Milliseconds()
			}
			event.EmitNodeSelected(group, node, scoreMS, false)
		}

		anyGroupMissing := len(preservedGroups) > 0
		if !anyGroupMissing {
			for group, ng := range c.NodeGroups {
				if (len(ng.WAN) > 0 || len(ng.LAN) > 0) && mergedBest[group] == "" {
					anyGroupMissing = true
					break
				}
			}
		}

		hasAnyNode := false
		for _, node := range mergedBest {
			if node != "" {
				hasAnyNode = true
				break
			}
		}
		if c.healthTracker != nil {
			detail := ""
			if !hasAnyNode {
				detail = c.MajorNodeGroup
			}
			c.healthTracker.SetNodesAvailable(hasAnyNode, detail)
		}

		c.l3TunnelMu.Lock()
		tunnel := c.l3Tunnel
		c.l3TunnelMu.Unlock()
		if tunnel != nil {
			tunnel.evictStaleConns(mergedBest, c.MajorNodeGroup)
		}

		nextDelay := interval
		if anyGroupMissing && retryDelay > 0 {
			if retryDelay < nextDelay {
				nextDelay = retryDelay
			}
			retryDelay *= 2
			if retryMax > 0 && retryDelay > retryMax {
				retryDelay = retryMax
			}
		} else {
			retryDelay = retryInitial
		}
		timer.Reset(nextDelay)
	}
}
