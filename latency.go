package main

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/tonkeeper/tongo/liteapi"
)

type latency struct {
	min    time.Duration
	max    time.Duration
	avg    time.Duration
	median time.Duration
	count  int
}

type latencyMeter struct {
	ctx      context.Context
	cancel   context.CancelFunc
	interval time.Duration
	options  []liteapi.Option
}

func newLatencyMeter(interval time.Duration, options ...liteapi.Option) latencyMeter {
	res := latencyMeter{interval: interval, options: options}
	res.ctx, res.cancel = context.WithCancel(context.Background())
	return res
}

func (lm latencyMeter) run(yield func(latency) bool) {
	var s1 []masterchainBlock
	var mu sync.Mutex
	go func() {
		for _, blk := range newIterator(lm.ctx, nil, lm.options...).masterchainBlocks {
			mu.Lock()
			s1 = append(s1, blk)
			mu.Unlock()
		}
	}()
	var s2 []masterchainBlock
	for range time.NewTicker(lm.interval).C {
		mu.Lock()
		s1, s2 = s2[:0], s1
		mu.Unlock()
		if len(s2) == 0 {
			if !yield(latency{}) {
				lm.cancel()
				return
			}
			continue
		}
		var min time.Duration
		var max time.Duration
		var sum time.Duration
		for i, blk := range s2 {
			v := blk.arrivalAge()
			if i == 0 || v < min {
				min = v
			}
			if max < v {
				max = v
			}
			sum += v
		}
		var median time.Duration
		slices.SortFunc(s2, func(a, b masterchainBlock) int {
			return cmp.Compare(a.arrivalAge(), b.arrivalAge())
		})
		if len(s2)%2 != 0 {
			median = s2[len(s2)/2].arrivalAge()
		} else {
			median = (s2[len(s2)/2-1].arrivalAge() + s2[len(s2)/2].arrivalAge()) / 2
		}
		l := latency{
			min:    min,
			max:    max,
			avg:    sum / time.Duration(len(s2)),
			median: median,
			count:  len(s2),
		}
		if !yield(l) {
			lm.cancel()
			return
		}
	}
}

func (l *latency) String() string {
	v := struct {
		Min    string
		Max    string
		Avg    string
		Median string
		Count  int
	}{
		Min:    l.min.String(),
		Max:    l.max.String(),
		Avg:    l.avg.String(),
		Median: l.median.String(),
		Count:  l.count,
	}
	res, _ := json.MarshalIndent(v, "", "   ")
	return string(res)
}
