package figures

func l12Modes() *Fig {
	return NewMap("l12-modes", "Where each upgrade mode starts: from a new savepoint, from the newest checkpoint, or from nothing",
		"s=savepoint", "l=last-state", "n=stateless").
		Bar("s", 0, 16, Blue, "stop").Flow("s", 17, 25, Blue, "").Bar("s", 26, 45, Green, "savepoint").Flow("s", 46, 54, Green, "").Step(1, "s", 58, Green, "=reads nothing again").
		Bar("l", 0, 16, Blue, "stop").Flow("l", 17, 25, Blue, "").Bar("l", 26, 45, Orange, "checkpoint").Flow("l", 46, 54, Orange, "").Step(2, "l", 58, Orange, "=reads a little again").
		Bar("n", 0, 16, Blue, "stop").Flow("n", 17, 54, Red, "").Step(3, "n", 58, Red, "=the state is gone")
}

func l12HA() *Fig {
	return New("l12-ha", "A new JobManager pod runs main() again; without high availability that is a new job, with it the old one goes on",
		"# Without high availability", "a=JobManager",
		"# With high availability", "b=JobManager", "s=store").
		Bar("a", 0, 26, Blue, "job, state").Step(1, "a", 31, Red, ">crash").Bar("a", 46, 100, Red, "main(): a new job, from nothing").
		Bar("b", 0, 26, Blue, "job, state").Arrow("b", 14, "s", 18, Green).Step(2, "s", 20, Green, "_>pointers").Crash("b", 31, ">crash").
		Step(3, "b", 49, Green, "").Arrow("s", 26, "b", 47, Green).Bar("b", 53, 100, Green, "main(): finds the old job")
}

func l13Backpressure() *Fig {
	return NewMap("l13-backpressure", "The bottleneck is the busy task whose neighbours before it are backpressured and whose neighbours after it are idle",
		"s=source", "p=parse", "e=enrich", "k=sink").
		Bar("s", 0, 34, Orange, "backpressured").Step(4, "s", 40, Orange, "=reads more slowly, Kafka keeps the rest").
		Bar("p", 0, 34, Orange, "backpressured").Step(3, "p", 40, Orange, "=has results and nowhere to put them").
		Bar("e", 0, 34, Red, "busy: 100%").Step(1, "e", 40, Red, "=the bottleneck").
		Bar("k", 0, 34, Gray, "idle").Step(2, "k", 40, Gray, "=waits for work")
}

func l13Skew() *Fig {
	return NewMap("l13-skew", "More tasks spread the other keys, but the hot key stays in one piece and its task stays too busy",
		"# 2 tasks", "a=task 0", "b=task 1",
		"# 4 tasks", "c=task 0", "d=task 1", "e=task 2", "f=task 3").
		Bar("a", 0, 60, Red, "the star").Bar("a", 61, 80, Blue, "others").Step(1, "a", 85, Red, "").Bar("b", 0, 20, Blue, "others").
		Bar("c", 0, 60, Red, "the star").Step(2, "c", 85, Red, "").Bar("d", 0, 13, Blue, "others").Bar("e", 0, 13, Blue, "others").Bar("f", 0, 13, Blue, "others")
}

func l13Barrier() *Fig {
	return NewMap("l13-barrier", "In a traffic jam an aligned barrier waits behind all records; an unaligned one jumps the queue and saves what it overtook",
		"# Aligned", "a=queue", "# Unaligned", "b=queue").
		Log("a", 0, Cell{"barrier", Orange}, Cell{"r", Blue}, Cell{"r", Blue}, Cell{"r", Blue}, Cell{"r", Blue}, Cell{"r", Blue}).Flow("a", 40, 50, Blue, "").
		Step(1, "a", 54, Red, "=waits for every record before it").
		Log("b", 0, Cell{"r", Blue}, Cell{"r", Blue}, Cell{"r", Blue}, Cell{"r", Blue}, Cell{"r", Blue}, Cell{"barrier", Green}).Flow("b", 40, 50, Green, "").
		Step(2, "b", 54, Green, "=goes first, r's are saved with it")
}

func l14Incremental() *Fig {
	return NewMap("l14-incremental", "A complete checkpoint uploads all files every time; an incremental one uploads only the files that the bucket does not have yet",
		"# Complete", "a=checkpoint 8", "# Incremental", "b=checkpoint 8", "c=after a merge").
		Log("a", 0, Cell{"file 1", Red}, Cell{"file 2", Red}, Cell{"file 3", Red}, Cell{"file 4", Red}).Step(1, "a", 48, Red, "=uploads everything again").
		Log("b", 0, Cell{"file 1", Gray}, Cell{"file 2", Gray}, Cell{"file 3", Gray}, Cell{"file 4", Green}).Step(2, "b", 48, Green, "=uploads one file").
		Log("c", 0, Cell{"files 1 to 4 in one", Orange}).Step(3, "c", 48, Orange, "=for once, a big upload")
}

func l14Recovery() *Fig {
	return New("l14-recovery", "The parts of an outage: noticing it, a new machine, downloading the state, and reading again what came since the checkpoint",
		"s=little state", "b=a lot of state").
		Crash("s", 2, "").Step(1, "s", 8, Gray, "").Bar("s", 12, 24, Gray, "notice").Step(2, "s", 28, Gray, "").Bar("s", 32, 47, Gray, "machine").Bar("s", 48, 52, Orange, "").Bar("s", 53, 72, Blue, "read again").
		Crash("b", 2, "").Bar("b", 12, 24, Gray, "notice").Bar("b", 32, 47, Gray, "machine").Step(3, "b", 51, Red, "").Bar("b", 55, 76, Red, "download").Step(4, "b", 80, Blue, "").Bar("b", 84, 100, Blue, "again")
}

func l15KeyGroups() *Fig {
	return NewMap("l15-key-groups", "With a maximum parallelism of 8, state is cut into 8 key groups; tasks own whole groups, so there is never work for more than 8",
		"a=2 tasks", "b=4 tasks", "c=8 tasks", "d=12 tasks").
		Bar("a", 7, 39, Blue, "0 1 2 3").Bar("a", 40, 72, Blue, "4 5 6 7").Step(1, "a", 3, Blue, "").
		Bar("b", 7, 22.5, Blue, "0 1").Bar("b", 23.5, 39, Blue, "2 3").Bar("b", 40, 55.5, Blue, "4 5").Bar("b", 56.5, 72, Blue, "6 7").Step(2, "b", 3, Blue, "").
		Log("c", 7, Cell{"0", Blue}, Cell{"1", Blue}, Cell{"2", Blue}, Cell{"3", Blue}, Cell{"4", Blue}, Cell{"5", Blue}, Cell{"6", Blue}, Cell{"7", Blue}).Step(3, "c", 3, Blue, "").
		Step(4, "d", 3, Red, "=not possible: there are only 8 groups")
}

func l15Adaptive() *Fig {
	return New("l15-adaptive", "When a machine is lost, the default scheduler waits for all its slots, the adaptive one goes on with fewer tasks",
		"m=machines", "d=default|scheduler", "a=adaptive|scheduler").
		Bar("m", 0, 28, Green, "two").Step(1, "m", 32, Red, "").Bar("m", 36, 70, Red, "one").Step(2, "m", 74, Green, "").Bar("m", 78, 100, Green, "two").
		Bar("d", 0, 28, Green, "4 tasks").Step(3, "d", 32, Red, "").Bar("d", 36, 74, Red, "waits for slots").Bar("d", 82, 100, Green, "4 tasks").
		Bar("a", 0, 28, Green, "4 tasks").Step(4, "a", 37, Green, "").Bar("a", 41, 74, Orange, "2 tasks").Bar("a", 82, 100, Green, "4 tasks")
}

func l15NewPartitions() *Fig {
	return New("l15-new-partitions", "Partitions that are added to a topic are not read until the source asks Kafka again, five minutes later by default",
		"o=partitions 0-3", "n=partitions 4-7", "j=job").
		Bar("o", 0, 100, Blue, "events").Step(1, "n", 18, Orange, "added").Bar("n", 22, 100, Orange, "events").
		Bar("j", 0, 18, Green, "reads all").Step(2, "j", 22, Red, "").Bar("j", 26, 70, Red, "reads 0-3, and reports nothing").
		Step(3, "j", 74, Green, "").Bar("j", 78, 100, Green, "reads all")
}
