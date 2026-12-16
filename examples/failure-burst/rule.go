package main

type txResult struct {
	Code uint32
}

type input struct {
	Schema  int
	Height  int64
	Results struct {
		Txs []txResult `json:"txs_results"`
	} `json:"block_results"`
}

type alert struct {
	Kind   string `json:"kind"`
	Failed int    `json:"failed"`
	Total  int    `json:"total"`
}

func observe(in input) map[string][]alert {
	txs := in.Results.Txs
	failed := 0
	for _, tx := range txs {
		if tx.Code != 0 {
			failed++
		}
	}
	items := []alert{}
	if len(txs) >= 10 && 2*failed >= len(txs) {
		items = append(items, alert{"failure_burst", failed, len(txs)})
	}
	return map[string][]alert{"signals": items}
}
