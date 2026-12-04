package sandbox

// Ownership is how an object's holder relates to the caller.
type Ownership int

const (
	OwnedSelf Ownership = iota + 1
	OwnedEarlier
	OwnedLater
	OwnedUnprovable
)

// epochFloor is the lowest epoch read as no epoch: a legacy nanosecond stamp.
const epochFloor = 1_000_000_000_000_000

// A Fence names one claim attempt. Epoch is read in the same store statement
// that took, re-held or observed the claim acted on, never re-read after release.
type Fence struct {
	Epoch uint64
	Token string
	// Gen orders the claims of one epoch for a sandbox delete; a recovery that keeps the sandbox raises it.
	Gen uint64
}

func (f Fence) epoch() uint64 {
	if f.Epoch >= epochFloor {
		return 0
	}
	return f.Epoch
}

// Mode is the operation that asks for the classification.
type Mode int

const (
	// ForCreate replaces an earlier holder. Equal epochs with different tokens are later.
	ForCreate Mode = iota
	// ForDelete acts on an object epoch at or below the caller's, and on an object with no epoch when the caller has none. Only a higher one is later, or, at the caller's epoch, a higher Gen unless the caller is the operator.
	ForDelete
)

// Classify reports how the holder stamped object relates to caller. Create
// treats earlier as replaceable; later and unprovable fail ErrSuperseded.
// Deletes act on self and earlier; later and unprovable fail ErrFenced.
func Classify(object, caller Fence, mode Mode) Ownership {
	oe, ce := object.epoch(), caller.epoch()
	switch {
	case caller.Token == "":
		return OwnedUnprovable
	case mode == ForDelete && caller.Token != OperatorToken && oe == ce && object.Gen > caller.Gen:
		return OwnedLater
	case object.Token == caller.Token:
		return OwnedSelf
	case object.Token == "":
		return OwnedEarlier
	case oe > 0 && ce > 0:
		if oe < ce || (mode == ForDelete && oe == ce) {
			return OwnedEarlier
		}
		return OwnedLater
	case oe == 0 && ce == 0:
		if mode == ForDelete || object.Token < caller.Token {
			return OwnedEarlier
		}
		return OwnedLater
	case oe == 0:
		return OwnedEarlier
	default:
		return OwnedLater
	}
}

// Acts reports whether caller may replace (ForCreate) or remove (ForDelete) the
// holder that stamped object: its own, or an earlier one.
func Acts(object, caller Fence, mode Mode) bool {
	o := Classify(object, caller, mode)
	return o == OwnedSelf || o == OwnedEarlier
}

// OperatorToken is the caller token of a delete that holds no claim: a
// terminal delete or a reaper. It never equals an object's token, so only the
// epoch decides.
const OperatorToken = "operator"

// OperatorFence is the Fence of a caller that holds no claim token and acts
// on the claim epoch it read.
func OperatorFence(epoch uint64) Fence { return Fence{Epoch: epoch, Token: OperatorToken} }
