package wire

// The numbers of the enumerations of syngo.proto.

// Code says why a request was not done. The first fifteen are the errors of the public package,
// one for one.
const (
	CodeNotFound        uint32 = 1
	CodeExists          uint32 = 2
	CodeDuplicate       uint32 = 3
	CodeConflict        uint32 = 4
	CodeReadOnly        uint32 = 5
	CodeTxDone          uint32 = 6
	CodeTxExpired       uint32 = 7
	CodeClosed          uint32 = 8
	CodeInvalidDocument uint32 = 9
	CodeInvalidQuery    uint32 = 10
	CodeInvalidIndex    uint32 = 11
	CodeInvalidName     uint32 = 12
	CodeFailed          uint32 = 13
	CodeTooLarge        uint32 = 14
	CodeCorrupt         uint32 = 15
)

// What only a server says.
const (
	CodeUnauthenticated uint32 = 30
	CodeForbidden       uint32 = 31
	CodeNoDatabase      uint32 = 32
	CodeStale           uint32 = 33
	CodeBusy            uint32 = 34
	CodeCancelled       uint32 = 35
	CodeUnsupported     uint32 = 36
	CodeProtocol        uint32 = 37
	CodeInternal        uint32 = 38
	CodeNoUser          uint32 = 39
	CodeLastAdmin       uint32 = 40
	CodeNoIdentity      uint32 = 41
	CodeNoKept          uint32 = 42
	CodeNoSpace         uint32 = 43
	CodeBackup          uint32 = 44
	CodePassphrase      uint32 = 45
)

// What only a cluster says.
const (
	CodeNotFresh        uint32 = 46
	CodeNoMajority      uint32 = 47
	CodeNotComplete     uint32 = 48
	CodeClocksDisagree  uint32 = 49
	CodePositionUnknown uint32 = 50
	CodePositionLost    uint32 = 51
)

// What may be done again after an error (Error.Again). It is a permission, set only where the
// moment or the node refused: a value nobody knows is none.
const (
	AgainNone uint32 = 0
	// AgainRequest: the request did nothing and may be sent again, here or at another node; one
	// that stands on its session (a transaction, a cursor, an upload) on that session only.
	AgainRequest uint32 = 1
	// AgainFunction: the transaction is over and nothing of it was written; its function may be
	// run again from its Begin. The request itself is never sent again.
	AgainFunction uint32 = 2
)

// What will do for the answer to a read (Request.WillDo), as bits.
const (
	WillDoStale   uint32 = 1
	WillDoPartial uint32 = 2
)

// The roles of a session.
const (
	RoleNone  uint8 = 0
	RoleRead  uint8 = 1
	RoleWrite uint8 = 2
	RoleAdmin uint8 = 3
)

// The modes of Put.
const (
	WritePut     uint8 = 0
	WriteInsert  uint8 = 1
	WriteReplace uint8 = 2
)

// The states of Write.Expiry.
const (
	ExpiryUnstated uint8 = 0
	ExpiryNever    uint8 = 1
	ExpiryIn       uint8 = 2
	ExpiryAt       uint8 = 3
)

// The states of Write.Meta.
const (
	MetaUnstated uint8 = 0
	MetaNone     uint8 = 1
	MetaSet      uint8 = 2
)

// The details of an Error, by the number of the field that holds them.
const (
	DetailNone      uint8 = 0
	DetailDuplicate uint8 = 3
	DetailDocument  uint8 = 4
	DetailQuery     uint8 = 5
	DetailConflict  uint8 = 6
	DetailWait      uint8 = 7
	DetailLost      uint8 = 9
)
