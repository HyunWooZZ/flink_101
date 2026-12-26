package figures

func l4TTL() *Fig {
	return New("l4-ttl", "While the job is down, the clock of a time to live goes on and the state is forgotten; event time stands still with the job",
		"e=events", "j=job", "t=TTL of 20 s", "m=event-time|timer").
		Step(1, "e", 6, Blue, "e7").Arrow("e", 6, "j", 10, Blue).Bar("j", 0, 24, Green, "runs").Bar("j", 28, 66, Red, "down for 25 s").Bar("j", 70, 100, Green, "runs").
		Bar("t", 10, 56, Blue, "remembers e7").Step(2, "t", 60, Red, "_forgets e7").
		Bar("m", 10, 26, Blue, "").Bar("m", 27, 68, Gray, "stands still").Bar("m", 69, 86, Blue, "remembers e7").
		Step(3, "e", 76, Orange, "e7, a copy").Arrow("e", 76, "j", 80, Orange).
		Step(4, "t", 84, Red, "_lets it pass").Step(5, "m", 90, Green, "_removes it")
}

func l4LateStart() *Fig {
	return New("l4-late-start", "The start of a match can arrive after its end; deciding when a timer fires gives the same answer for both orders",
		"# Decides when a record arrives", "a=events", "x=function",
		"# Decides when the timer fires", "b=events", "y=function").
		Step(1, "a", 6, Blue, "end").Arrow("a", 6, "x", 10, Red).Step(2, "x", 12, Red, "_>no start: wrong alarm").
		Note("a", 40, "start").Arrow("a", 40, "x", 44, Gray).
		Step(3, "b", 6, Blue, "end").Arrow("b", 6, "y", 10, Blue).Bar("y", 11, 84, Blue, "remembers what came").
		Step(4, "b", 40, Blue, "start").Arrow("b", 40, "y", 44, Blue).
		Step(5, "y", 88, Green, "_<timer: both are there")
}

func l5Restore() *Fig {
	return New("l5-restore", "After a crash, state and offsets go back together to the newest checkpoint, and everything after it is read again",
		"s=source", "c=count", "k=checkpoint").
		Bar("s", 0, 26, Blue, "reads 1 to 100").Step(1, "s", 30, Green, ">barrier").Arrow("s", 30, "c", 34, Green).
		Bar("c", 0, 34, Blue, "count: 100").Arrow("c", 36, "k", 40, Green).Step(2, "k", 42, Green, "_offset 100, count 100").
		Bar("s", 40, 54, Blue, "to 140").Bar("c", 40, 54, Blue, "140").Step(3, "c", 58, Red, "crash").
		Arrow("k", 62, "c", 74, Green).Step(4, "c", 76, Green, "").Bar("c", 79, 100, Green, "from 100").
		Step(5, "s", 76, Orange, "").Bar("s", 79, 100, Orange, "from 101")
}

func l5Field() *Fig {
	return New("l5-field", "A Java field lives in one TaskManager and is gone after a crash; keyed state comes back from the checkpoint",
		"f=a Java field", "v=ValueState", "k=checkpoint").
		Step(1, "f", 3, Blue, "").Bar("f", 7, 44, Blue, "count: 57").Step(2, "f", 50, Red, ">crash").Bar("f", 64, 100, Red, "count: 0").
		Bar("v", 7, 44, Blue, "count: 57").Arrow("v", 24, "k", 30, Green).Step(3, "k", 32, Green, "_57").Crash("v", 50, "").
		Arrow("k", 36, "v", 62, Green).Bar("v", 64, 100, Green, "count: 57").Step(4, "v", 60, Green, "")
}

func l5JobManager() *Fig {
	return New("l5-jobmanager", "Without high availability a new JobManager knows nothing; with it, it finds the job and its newest checkpoint in a store",
		"# Without high availability", "a=JobManager",
		"# With high availability", "b=JobManager", "s=store").
		Bar("a", 0, 34, Blue, "knows checkpoint 12").Step(1, "a", 39, Red, ">crash").Bar("a", 56, 100, Red, "new one: which job?").
		Bar("b", 0, 34, Blue, "knows checkpoint 12").Arrow("b", 16, "s", 20, Green).Step(2, "s", 22, Green, "_job, checkpoint 12").Crash("b", 39, ">crash").
		Arrow("s", 28, "b", 54, Green).Step(3, "b", 56, Green, "").Bar("b", 60, 100, Green, "restores checkpoint 12")
}

func l6Twice() *Fig {
	return New("l6-twice", "The job goes back to the checkpoint after a crash and writes the receipts after it a second time",
		"j=job", "o=receipts").
		Step(1, "j", 6, Green, "checkpoint").
		Bar("j", 12, 24, Blue, "p8").Arrow("j", 18, "o", 24, Blue).Step(2, "o", 26, Blue, "_receipt p8").
		Step(3, "j", 40, Red, ">crash: back to the checkpoint").
		Bar("j", 72, 84, Orange, "p8").Arrow("j", 78, "o", 84, Red).Step(4, "o", 86, Red, "_receipt p8, again")
}

func l6TwoPhase() *Fig {
	return New("l6-two-phase", "The sink writes into an open transaction, notes it in the checkpoint, and commits it when the checkpoint is complete",
		"s=sink", "k=checkpoint", "t=transaction 7", "r=readers|read_committed").
		Step(1, "s", 3, Blue, ">writes receipts").Arrow("s", 3, "t", 8, Blue).Bar("t", 9, 66, Orange, "open").
		Step(2, "s", 32, Blue, ">barrier: flushes").Arrow("s", 32, "k", 42, Blue).Step(3, "k", 44, Green, "_complete, names 7").
		Step(4, "s", 66, Green, ">commits 7").Arrow("s", 66, "t", 69, Green).Bar("t", 70, 100, Green, "committed").
		Bar("r", 9, 68, Red, "see nothing yet").Step(5, "r", 72, Green, "").Bar("r", 76, 100, Green, "see all")
}

func l6Timeout() *Fig {
	return New("l6-timeout", "If an outage is longer than the transaction's timeout, Kafka aborts a transaction that a complete checkpoint names, and its receipts are lost",
		"j=job", "k=checkpoint", "t=transaction 7").
		Bar("j", 0, 26, Blue, "writes").Bar("t", 6, 58, Orange, "open: timeout runs").
		Arrow("j", 22, "k", 28, Green).Step(1, "k", 30, Green, "_complete, names 7").
		Step(2, "j", 34, Red, ">down, before the commit").
		Step(3, "t", 62, Red, "").Bar("t", 66, 100, Red, "aborted by Kafka").
		Step(4, "j", 78, Red, "back: 7 is gone").Arrow("k", 36, "j", 76, Gray)
}

func l6Source() *Fig {
	return New("l6-source", "A game server that gets no answer sends its event again; to the job these are two purchases, and it commits a receipt for each",
		"g=game server", "k=Kafka", "j=job", "o=receipts").
		Step(1, "g", 3, Blue, ">p8").Arrow("g", 3, "k", 8, Blue).Step(2, "g", 26, Red, ">no answer: p8 again").Arrow("g", 26, "k", 31, Red).
		Log("k", 8, Cell{"p8", Blue}).Log("k", 32, Cell{"p8", Red}).
		Arrow("k", 12, "j", 46, Blue).Arrow("k", 37, "j", 60, Red).Step(3, "j", 62, Blue, ">reads each one once").
		Arrow("j", 64, "o", 72, Red).Step(4, "o", 74, Red, "_two receipts, both committed")
}

func l7Savepoint() *Fig {
	return New("l7-savepoint", "Stopped without a savepoint, a new version starts with empty state; with one it goes on with the same state and offsets",
		"# Just replaced", "a=job",
		"# Stop with savepoint", "b=job", "s=savepoint").
		Bar("a", 0, 30, Blue, "version 1").Step(1, "a", 34, Red, "").Bar("a", 60, 100, Red, "version 2: count 0").
		Bar("b", 0, 30, Blue, "version 1").Step(2, "b", 34, Blue, ">stop").Arrow("b", 34, "s", 38, Blue).Step(3, "s", 40, Green, "_state and offsets").
		Arrow("s", 44, "b", 55, Green).Step(4, "b", 57, Green, "").Bar("b", 60, 100, Green, "version 2: goes on")
}

func l7UID() *Fig {
	return NewMap("l7-uid", "A savepoint maps operator IDs to state; an ID that Flink computed changes with the graph, one you chose does not",
		"# IDs that Flink computed", "a=savepoint", "b=version 2",
		"# IDs that you chose", "c=savepoint", "d=version 2").
		Log("a", 0, Cell{"cbc357: totals", Blue}).Log("b", 0, Cell{"90bea6: totals", Red}).Step(1, "a", 32, Gray, "=one ID per operator").Step(2, "b", 32, Red, "=a filter was added: another ID, no state").
		Log("c", 0, Cell{"totals", Blue}).Log("d", 0, Cell{"totals", Green}).Step(3, "c", 32, Green, "=the same name on both sides").Step(4, "d", 32, Green, "=finds its state")
}
