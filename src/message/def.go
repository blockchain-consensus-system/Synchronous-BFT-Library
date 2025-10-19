package message

type TypeOfMessage int

const (
	RBC_ALL           TypeOfMessage = 1
	RBC_SEND          TypeOfMessage = 2
	RBC_ECHO          TypeOfMessage = 3
	RBC_READY         TypeOfMessage = 4
	ABA_ALL           TypeOfMessage = 5
	ABA_INIT          TypeOfMessage = 101
	ABA_PREPARE1      TypeOfMessage = 102
	ABA_PREPARE2      TypeOfMessage = 103
	ABA_BVAL          TypeOfMessage = 6
	ABA_AUX           TypeOfMessage = 7
	ABA_CONF          TypeOfMessage = 8
	ABA_FINAL         TypeOfMessage = 9
	ABA_INIT_MBA      TypeOfMessage = 104
	ABA_PREPARE1_MBA  TypeOfMessage = 105
	ABA_PREPARE2_MBA  TypeOfMessage = 106
	ABA_BVAL_MBA      TypeOfMessage = 107
	ABA_AUX_MBA       TypeOfMessage = 108
	ABA_CONF_MBA      TypeOfMessage = 109
	ABA_FINAL_MBA     TypeOfMessage = 110
	ABA_DIST_MBA      TypeOfMessage = 111
	ABA_PROPOSE_MBA   TypeOfMessage = 112
	ABA_VOTE_MBA      TypeOfMessage = 113
	ABA_BLAME_MBA     TypeOfMessage = 114
	ABA_QUITVIEW_MBA  TypeOfMessage = 115
	ABA_VC_MBA        TypeOfMessage = 116
	ABA_NEW_MBA       TypeOfMessage = 117
	ABA_TERMINATE_MBA TypeOfMessage = 118
	ABA_NEWCERT_MBA   TypeOfMessage = 119
	PRF               TypeOfMessage = 10
	ECRBC_ALL         TypeOfMessage = 11
	CBC_ALL           TypeOfMessage = 12
	CBC_SEND          TypeOfMessage = 13
	CBC_REPLY         TypeOfMessage = 14
	CBC_ECHO          TypeOfMessage = 15
	CBC_EREPLY        TypeOfMessage = 16
	CBC_READY         TypeOfMessage = 17
	MVBA_DISTRIBUTE   TypeOfMessage = 18
	EVCBC_ALL         TypeOfMessage = 19
	RETRIEVE          TypeOfMessage = 20
	SIMPLE_SEND       TypeOfMessage = 21
	ECHO_SEND         TypeOfMessage = 22
	ECHO_REPLY        TypeOfMessage = 23
	GC_ALL            TypeOfMessage = 24
	GC_FORWARD        TypeOfMessage = 25
	GC_ECHO           TypeOfMessage = 26
	GC_READY          TypeOfMessage = 27
	GC_CAST           TypeOfMessage = 28
	SIMPLE_PROOF      TypeOfMessage = 29
	PLAINCBC_ALL      TypeOfMessage = 30
	DISPERSE          TypeOfMessage = 31
	MBA_ALL           TypeOfMessage = 32
	MBA_ECHO          TypeOfMessage = 33
	MBA_FORWARD       TypeOfMessage = 34
	MBA_DISTRIBUTE    TypeOfMessage = 35
	BFT_MBA_PROPOSE   TypeOfMessage = 36
	SYNC_ALL          TypeOfMessage = 37
)

type ProtocolType int

const (
	RBC         ProtocolType = 1
	ABA         ProtocolType = 2
	ECRBC       ProtocolType = 3
	CBC         ProtocolType = 4
	EVCBC       ProtocolType = 5
	MVBA        ProtocolType = 6
	SIMPLE      ProtocolType = 7
	ECHO        ProtocolType = 8
	GC          ProtocolType = 9
	SIMPLEPROOF ProtocolType = 10
	PLAINCBC    ProtocolType = 11
	MBA         ProtocolType = 12
	BFT_MBA     ProtocolType = 13
	SYNC        ProtocolType = 14
)

type HashMode int

const (
	DEFAULT_HASH HashMode = 0
	MERKLE       HashMode = 1
)
