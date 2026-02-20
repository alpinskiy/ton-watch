package main

import (
	"cmp"
	"context"
	"log"
	"slices"
	"time"

	"github.com/tonkeeper/tongo"
	"github.com/tonkeeper/tongo/liteapi"
	"github.com/tonkeeper/tongo/tlb"
	"github.com/tonkeeper/tongo/ton"
	"golang.org/x/sync/errgroup"
)

type iterator struct {
	ctx     context.Context
	cancel  context.CancelFunc
	client  *liteapi.Client
	options []liteapi.Option
	err     error
}

type slice struct {
	master   masterchainBlock
	shards   []block
	shardIDs map[tongo.BlockIDExt]struct{}
}

type masterchainBlock struct {
	block
	timestamp time.Time
}

type block struct {
	ton.BlockIDExt
	tlb.Block
	timestamp time.Time
}

func newIterator(ctx context.Context, client *liteapi.Client, options ...liteapi.Option) iterator {
	res := iterator{client: client, options: options}
	res.ctx, res.cancel = context.WithCancel(ctx)
	return res
}

func (it iterator) masterchainBlocks(yield func(int, masterchainBlock) bool) {
	if it.client == nil {
		cli, err := liteapi.NewClient(it.options...)
		if err != nil {
			log.Println(err)
			it.err = err
			return
		}
		it.client = cli
	}
	ch := make(chan masterchainBlock, 1024)
	go func() {
		for _, id := range it.masterchainBlockIDs {
			ch <- masterchainBlock{
				block:     block{BlockIDExt: id},
				timestamp: time.Now(),
			}
		}
	}()
	i := 0
	for blk := range ch {
		for {
			var err error
			ctx, cancel := context.WithTimeout(it.ctx, 10*time.Second)
			blk.Block, err = it.client.GetBlock(ctx, blk.BlockIDExt)
			blk.timestamp = time.Now()
			cancel()
			if err != nil {
				log.Println(err)
				time.Sleep(50 * time.Millisecond)
				continue
			}
			if !yield(i, blk) {
				it.cancel()
				return
			}
			break
		}
		i++
	}
}

func (it iterator) masterchainBlockIDs(yield func(int, tongo.BlockIDExt) bool) {
	if it.client == nil {
		cli, err := liteapi.NewClient(it.options...)
		if err != nil {
			it.err = err
			return
		}
		it.client = cli
	}
	info, err := it.client.GetMasterchainInfo(it.ctx)
	if err != nil {
		it.err = err
		return
	}
	var blk ton.BlockIDExt
	for it.ctx.Err() == nil {
		var err error
		blk, err = it.client.WaitMasterchainBlock(it.ctx, info.Last.Seqno, time.Second)
		if err == nil {
			break
		}
		log.Println(err)
	}
	i := 0
	for it.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(it.ctx, 10*time.Second)
		next, err := it.client.WaitMasterchainBlock(ctx, blk.Seqno+1, 15*time.Second)
		cancel()
		if err != nil {
			log.Println(err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if !yield(i, next) {
			it.cancel()
			break
		}
		blk = next
		i++
	}
	it.err = err
}

func (it iterator) slices(yield func(slice) bool) {
	var err error
	var prevBlockShardIDs map[tongo.BlockIDExt]struct{}
	for i, blk := range it.masterchainBlocks {
		var slc slice
		slc, err = it.getSlice(blk, prevBlockShardIDs)
		if err != nil {
			log.Println(err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if i > 0 && !yield(slc) {
			it.cancel()
			break
		}
		prevBlockShardIDs = slc.shardIDs
	}
	it.err = err
}

func (it iterator) getSlice(mc masterchainBlock, prevBlockShardIDs map[tongo.BlockIDExt]struct{}) (slice, error) {
	queue := shardBlockIDs(mc.Block)
	res := slice{
		master:   mc,
		shardIDs: make(map[tongo.BlockIDExt]struct{}, len(queue)),
	}
	for _, shardID := range queue {
		res.shardIDs[shardID] = struct{}{}
	}
	if prevBlockShardIDs == nil {
		return res, nil
	}
	for len(queue) != 0 {
		g, ctx := errgroup.WithContext(it.ctx)
		blocks := make([]block, 0, len(queue))
		for _, v := range queue {
			if v.Seqno == 0 {
				continue
			}
			if _, ok := prevBlockShardIDs[v]; ok {
				continue
			}
			blocks = append(blocks, block{BlockIDExt: v})
			blockID := v
			block := &blocks[len(blocks)-1]
			g.Go(func() (err error) {
				block.Block, err = it.client.GetBlock(ctx, blockID)
				block.timestamp = time.Now()
				return err
			})
		}
		err := g.Wait()
		if err != nil {
			return slice{}, err
		}
		queue = queue[:0]
		for _, blk := range blocks {
			res.shards = append(res.shards, blk)
			ids, err := tongo.GetParents(blk.Info)
			if err != nil {
				return slice{}, err
			}
			for _, id := range ids {
				if _, ok := prevBlockShardIDs[id]; ok {
					continue
				}
				if _, ok := res.shardIDs[id]; ok {
					continue
				}
				queue = append(queue, id)
			}
		}
	}
	slices.SortFunc(res.shards, func(a, b block) int {
		res := cmp.Compare(a.Info.StartLt, b.Info.StartLt)
		if res != 0 {
			return res
		}
		return cmp.Compare(a.Info.EndLt, b.Info.EndLt)
	})
	return res, nil
}

func (blk masterchainBlock) arrivalAge() time.Duration {
	getUTime := time.Unix(int64(blk.Info.GenUtime), 0)
	return blk.timestamp.Sub(getUTime)
}

func shardBlockIDs(blk tlb.Block) []ton.BlockIDExt {
	if !blk.Extra.Custom.Exists {
		return nil
	}
	count := 0
	items := blk.Extra.Custom.Value.Value.ShardHashes.Items()
	for _, item := range items {
		for _, v := range item.Value.Value.BinTree.Values {
			if v.SeqNo() != 0 {
				count += 1
			}
		}
	}
	if count == 0 {
		return nil
	}
	res := make([]ton.BlockIDExt, 0, count)
	for _, item := range items {
		for _, v := range item.Value.Value.BinTree.Values {
			if v.SeqNo() == 0 {
				continue
			}
			res = append(res, ton.ToBlockId(v, int32(item.Key)))
		}
	}
	return res
}
