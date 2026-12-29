package kvraft

import (
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/tester1"
)


type Clerk struct {
	clnt    *tester.Clnt
	servers []string
	leader int // last successful leader (index into servers[])
	// You can add to this struct.
}

func MakeClerk(clnt *tester.Clnt, servers []string) kvtest.IKVClerk {
	ck := &Clerk{clnt: clnt, servers: servers}
	// You'll have to add code here.
	ck.leader = ck.Leader()
	return ck
}

func (ck *Clerk) Leader() int {
	return ck.leader
}

// Get fetches the current value and version for a key.  It returns
// ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
//
// You can send an RPC to server i with code like this:
// ok := ck.clnt.Call(ck.servers[i], "KVServer.Get", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// You will have to modify this function.
	args := rpc.GetArgs{}
	args.Key = key

	for {	
		reply := rpc.GetReply{}
		ok := ck.clnt.Call(ck.servers[ck.Leader()], "KVServer.Get", &args, &reply)
		if ok {
			if reply.Err == rpc.ErrNoKey || reply.Err == rpc.OK{
				return reply.Value, reply.Version, reply.Err
			} else{
				ck.leader = (ck.Leader()+1) % len(ck.servers)
			}
			
		} else{
			ck.leader = (ck.Leader()+1) % len(ck.servers)
			time.Sleep(100 * time.Millisecond)
		}
	}
	// return "", 0, rpc.ErrNoKey
}

// Put updates key with value only if the version in the
// request matches the version of the key at the server.  If the
// versions numbers don't match, the server should return
// ErrVersion.  If Put receives an ErrVersion on its first RPC, Put
// should return ErrVersion, since the Put was definitely not
// performed at the server. If the server returns ErrVersion on a
// resend RPC, then Put must return ErrMaybe to the application, since
// its earlier RPC might have been processed by the server successfully
// but the response was lost, and the the Clerk doesn't know if
// the Put was performed or not.
//
// You can send an RPC to server i with code like this:
// ok := ck.clnt.Call(ck.servers[i], "KVServer.Put", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	// You will have to modify this function.
	arg := rpc.PutArgs{}
	arg.Key = key
	arg.Value = value
	arg.Version = version
	first := true
	for {
		reply := rpc.PutReply{}

		ok := ck.clnt.Call(ck.servers[ck.Leader()], "KVServer.Put", &arg, &reply)
		if ok{
			err := reply.Err
			if err == rpc.ErrVersion && !first{
				return rpc.ErrMaybe
			}
			if err == rpc.OK || err == rpc.ErrNoKey || (err == rpc.ErrVersion && first){
				return err
			} else {
				ck.leader = (ck.Leader()+1) % len(ck.servers)

			}
		} else{
			ck.leader = (ck.Leader()+1) % len(ck.servers)
			time.Sleep(100 * time.Millisecond)
		}
		first = false

	}
	// return rpc.ErrNoKey
}
