package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

// type TaskType int
// const (
// 	Map TaskType = iota
// 	Reduce
// )

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

type MarkTaskDoneArgs struct{
	TaskType int
	TaskID int
}

type GetTaskArgs struct{
	Worker int
}
type GetTaskReply struct{
	Filename string
	TaskId int
	TaskType int
	Wait bool
	Exit bool
	NReduce int
	NMap int

}

// Add your RPC definitions here.

