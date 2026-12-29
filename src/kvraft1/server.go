package kvraft

import (
	"bytes"
	"sync"
	"log"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	tester "6.5840/tester1"
)


type Value struct{
	Value string
	Version rpc.Tversion
}

type KVServer struct {
	me  int
	mu sync.Mutex
	rsm *rsm.RSM

	// Your definitions here.
	KeyValueVersion map[string]Value
}

type OpType struct{
	Name string
	Val any
}

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15
func (kv *KVServer) DoOp(req any) any {
	// Your code here
	op_req := req.(OpType)
	if (op_req.Name == "GET"){
		reply := rpc.GetReply{}
		kv.mu.Lock()
		if val, ok := kv.KeyValueVersion[op_req.Val.(rpc.GetArgs).Key]; ok{
			reply.Value = val.Value
			reply.Version = val.Version
			reply.Err = rpc.OK
		} else{
			reply.Value = ""
			reply.Version = 0
			reply.Err = rpc.ErrNoKey
		}
		kv.mu.Unlock()
		return reply
	}
	if (op_req.Name == "PUT"){
		args := op_req.Val.(rpc.PutArgs)
		key := args.Key
		value := args.Value
		version := args.Version
		kv.mu.Lock()
		reply := rpc.PutReply{}
		if val, ok := kv.KeyValueVersion[key]; ok{
			if val.Version == version{
				kv.KeyValueVersion[key] = Value{value, version+1}
				reply.Err = rpc.OK
			} else{
				reply.Err = rpc.ErrVersion
			}
		} else{
			if version == 0{
				kv.KeyValueVersion[key] = Value{value, version+1}
				reply.Err = rpc.OK
			} else{
				reply.Err = rpc.ErrNoKey
			}
		}
		kv.mu.Unlock()
		return reply
	}
	
	return nil
}

func (kv *KVServer) Snapshot() []byte {
	// Your code here
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	e.Encode(kv.KeyValueVersion)

	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	// Your code here
	if len(data) < 1 { // bootstrap without any state?
		return
	}
	
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var KeyValueVersion = make(map[string]Value)
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if err := d.Decode(&KeyValueVersion); err != nil {
		log.Fatalf("S%d Restore decode error: %v", kv.me, err)
	}
	kv.KeyValueVersion = KeyValueVersion
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a GetReply: rep.(rpc.GetReply)
	r_err, res := kv.rsm.Submit(OpType{Name: "GET", Val: *args})
	if r_err == rpc.ErrWrongLeader{
		reply.Value = ""
		reply.Version = 0
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = res.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a PutReply: rep.(rpc.PutReply)
	r_err, res := kv.rsm.Submit(OpType{Name: "PUT", Val: *args})
	if r_err == rpc.ErrWrongLeader{
		reply.Err = rpc.ErrWrongLeader
		return
	}
	*reply = res.(rpc.PutReply)

}

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []any {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(OpType{})

	kv := &KVServer{me: me}

	kv.KeyValueVersion = make(map[string]Value, 1)
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.
	return []any{kv, kv.rsm.Raft()}
}

func NewServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, grp tester.Tgid, srv int, persister *tester.Persister) []any {
	return StartKVServer(ends, Gid, srv, persister, tester.MaxRaftState)
}
