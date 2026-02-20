package main

import (
	"log"
	"net/http"
	"time"

	"github.com/tonkeeper/tongo/config"
	"github.com/tonkeeper/tongo/liteapi"
)

func main() {
	var conf *config.GlobalConfigurationFile
	// conf = mainnet()
	conf = testnet()
	if len(conf.LiteServers) == 0 {
		log.Fatal("server list empty")
	}
	ch := make([]chan latency, len(conf.LiteServers))
	for i := range conf.LiteServers {
		ch[i] = make(chan latency, 1)
		go func(i int) {
			for v := range newLatencyMeter(time.Minute, func(o *liteapi.Options) error {
				o.LiteServers = append(o.LiteServers, conf.LiteServers[i])
				o.MaxConnections = 100
				return nil
			}).run {
				ch[i] <- v
			}
		}(i)
	}
	s := make([]latency, len(conf.LiteServers))
	log.Println("Number of servers", len(s))
	for {
		for i := range s {
			v := <-ch[i]
			s[i] = v
		}
		var indexOfMin int
		for i := 1; i < len(s); i++ {
			if s[i].count != 0 && s[i].median < s[indexOfMin].median {
				indexOfMin = i
			}
		}
		log.Println(conf.LiteServers[indexOfMin].Host, s[indexOfMin].String())
	}
}

func mainnet() *config.GlobalConfigurationFile {
	loadConfig("https://ton.org/global.config.json")
}

func testnet() *config.GlobalConfigurationFile {
	loadConfig("https://ton.org/testnet-global.config.json")
}

func loadConfig(url string)*config.GlobalConfigurationFile{
	log.Println(url)
	resp, err := http.Get(url)
	if err != nil {
		log.Fatal(err)
	}
	conf, err := config.ParseConfig(resp.Body)
	if err != nil {
		log.Fatal(err)
	}
	return conf
}
