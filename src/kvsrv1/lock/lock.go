package lock

import (
	"6.5840/kvtest1"
	"6.5840/kvsrv1/rpc"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	lockname string
	clientID string

	// You may add code here
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck, lockname: lockname, clientID: kvtest.RandValue(8)}
	// You may add code here
	return lk
}

func (lk *Lock) Maybe() bool {
	val, _, err := lk.ck.Get(lk.lockname)
	if (val == lk.clientID && err == rpc.OK){
		return true
	}
	return false
}


func (lk *Lock) Acquire() {
	for {
		val, ver, err := lk.ck.Get(lk.lockname)

		if (err == rpc.ErrNoKey){
			res := lk.ck.Put(lk.lockname, lk.clientID, 0)
			if res == rpc.OK{
				break
			} else if res == rpc.ErrMaybe{
				if lk.Maybe(){
					break
				}
			}
		}
		if (err == rpc.OK){
			if val == "" {
				res := lk.ck.Put(lk.lockname, lk.clientID, ver)
				if res == rpc.OK{
					break
				} else if res == rpc.ErrMaybe{
					if lk.Maybe(){
						break
					}
				}
			}
		}
	}
}


func (lk *Lock) Release() {
	// Your code here
	for{
		val, ver, _ := lk.ck.Get(lk.lockname)
		if (val == lk.clientID){
			lk.ck.Put(lk.lockname, "", ver)
		}else{
			break
		}
	}

}
