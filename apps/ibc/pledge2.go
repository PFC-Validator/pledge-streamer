package ibc

// Pledge-1 and Pledge-2 share a consensus chain ID. This checkpoint identifies
// the current Pledge-2 rehearsal. A new cut requires explicit re-verification.
const (
	Pledge2Slug         = "pledge-2"
	Pledge2Chain        = "pledgeway-rehearsal-1"
	Pledge2Height int64 = 24185200
	Pledge2Hash         = "7D71FCA0F31F60412CB86F6CA2CE827ABEBBE191E42E3752652319CA7D9EECA6"
)
