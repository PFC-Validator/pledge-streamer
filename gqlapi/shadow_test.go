package gqlapi

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestShadowDisabled(t *testing.T) {
	schema, e := Historical(nil, 1)
	if e != nil {
		t.Fatal(e)
	}
	res := schema.Exec(t.Context(), "{tlaLiquidityShadow}", "", nil)
	if len(res.Errors) != 0 || string(res.Data) != `{"tlaLiquidityShadow":null}` {
		t.Fatal(res.Errors, string(res.Data))
	}
}
func TestShadowParityDatabase(t *testing.T) {
	dsn := os.Getenv("TLA_LOCAL_REPORT_DATABASE")
	if dsn == "" {
		t.Skip("optional populated local shadow DB")
	}
	db, e := pgxpool.New(t.Context(), dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	schema, e := HistoricalWithShadow(db, 1, "", true)
	if e != nil {
		t.Fatal(e)
	}
	res := schema.Exec(t.Context(), "{tlaLiquidity{source} tlaLiquidityShadow tlaRewards{height observedWeeklyLuna theoreticalWeeklyLuna} missing:tlaLiquidityShadow(height:1)}", "", nil)
	var fields struct {
		TlaLiquidityShadow string
		TlaRewards         *struct {
			Height                                    int
			ObservedWeeklyLuna, TheoreticalWeeklyLuna *string
		}
		Missing, TlaLiquidity *string
	}
	if len(res.Errors) > 0 || json.Unmarshal(res.Data, &fields) != nil || fields.Missing != nil || fields.TlaLiquidity != nil || !json.Valid([]byte(fields.TlaLiquidityShadow)) || fields.TlaRewards == nil || fields.TlaRewards.Height < 1 {
		t.Fatal(res.Errors)
	}
	if r := fields.TlaRewards; r.Height == 24199737 && (r.ObservedWeeklyLuna == nil || r.TheoreticalWeeklyLuna == nil) {
		t.Fatal("missing native rates")
	}
}
