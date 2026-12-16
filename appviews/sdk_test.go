package appviews

import "testing"

func TestBankUnit(t *testing.T) {
	b, err := bankMetadata([]byte{18, 3, 10, 1, 'a', 18, 5, 10, 1, 'b', 16, 6})
	if err != nil || len(b.Units) != 2 || *b.Units[0].Exponent != 0 || *b.Units[1].Exponent != 6 {
		t.Fatal(b, err)
	}
}
