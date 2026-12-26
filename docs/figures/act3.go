package figures

func l8Interval() *Fig {
	return New("l8-interval", "A left event waits for partners within its interval; a right event after the upper bound finds nobody",
		"l=left", "s=state", "r=right").
		Step(1, "l", 12, Blue, "left event").Arrow("l", 12, "s", 15, Blue).Bar("s", 16, 66, Blue, "remembered until the upper bound").
		Step(2, "r", 38, Green, "_in the interval: a pair").Arrow("r", 38, "s", 42, Green).
		Step(3, "s", 70, Gray, "=").
		Step(4, "r", 86, Red, "_too late: no pair")
}

func l8RuleTime() *Fig {
	return New("l8-rule-time", "A rule reaches two tasks at different moments; counted from its arrival, the same purchase is judged differently, with a time of its own it is not",
		"p=purchase", "a=task 0", "b=task 1").
		Bar("a", 0, 30, Blue, "old rule").Step(1, "a", 34, Orange, "").Bar("a", 38, 100, Orange, "new rule").
		Bar("b", 0, 56, Blue, "old rule").Step(2, "b", 60, Orange, "").Bar("b", 64, 100, Orange, "new rule").
		Step(3, "p", 48, Red, "judged by either rule").Arrow("p", 48, "a", 48, Red).
		Step(4, "p", 84, Green, "validFrom decides")
}

func l9InFlight() *Fig {
	return New("l9-in-flight", "A task that waits for each answer handles one record at a time; with async I/O many requests are on their way at once",
		"# One after the other", "a=task",
		"# Async I/O, capacity 3", "b=request 1", "c=request 2", "d=request 3").
		Step(1, "a", 3, Red, "").Bar("a", 7, 34, Red, "waits for 1").Bar("a", 36, 63, Red, "waits for 2").Bar("a", 65, 92, Red, "waits for 3").
		Step(2, "b", 3, Green, "").Bar("b", 7, 34, Green, "1").Bar("b", 36, 63, Blue, "4").
		Bar("c", 9, 36, Green, "2").Bar("c", 38, 65, Blue, "5").
		Bar("d", 11, 38, Green, "3").Step(3, "d", 42, Green, "").Bar("d", 46, 73, Blue, "6")
}

func l9Order() *Fig {
	return New("l9-order", "With orderedWait a slow answer holds back the ones behind it; with unorderedWait they leave as they come, but never overtake a watermark",
		"q=answers", "o=orderedWait", "u=unorderedWait").
		Step(1, "q", 10, Green, "2").Step(2, "q", 22, Green, "3").Step(3, "q", 56, Red, "1, slow").
		Bar("o", 10, 56, Red, "2 and 3 wait for 1").Log("o", 60, Cell{"1", Green}, Cell{"2", Green}, Cell{"3", Green}).
		Log("u", 10, Cell{"2", Green}).Log("u", 22, Cell{"3", Green}).Log("u", 60, Cell{"1", Green}, Cell{"watermark", Gray})
}

func l10Changes() *Fig {
	return NewMap("l10-changes", "A changing result goes out as changes: a sink with a primary key keeps one row, a plain topic cannot take the old row back",
		"q=query", "k=upsert-kafka|with a key", "p=plain topic").
		Step(1, "q", 3, Blue, "").Log("q", 7, Cell{"+I Fox 1", Blue}, Cell{"-U Fox 1", Orange}, Cell{"+U Fox 2", Blue}).
		Step(2, "k", 3, Green, "").Bar("k", 7, 22, Green, "Fox 2").Note("k", 26, "=the newest record of a key is the row").
		Step(3, "p", 3, Red, "=takes only +I: Flink refuses the query")
}

func l10Temporal() *Fig {
	return New("l10-temporal", "A regular join corrects earlier results when the profile changes; a temporal join keeps the tier that was valid at the purchase",
		"f=profile", "b=purchases", "r=regular join", "t=temporal join").
		Bar("f", 0, 48, Gray, "silver").Step(1, "f", 52, Orange, "").Bar("f", 56, 100, Orange, "gold").
		Step(2, "b", 20, Blue, "p8").
		Bar("r", 22, 54, Gray, "p8: silver").Step(3, "r", 58, Red, "").Bar("r", 62, 100, Red, "p8: gold").
		Step(4, "t", 22, Green, "").Bar("t", 26, 100, Green, "p8: silver, and it stays")
}

func l10Silent() *Fig {
	return New("l10-silent", "A temporal join waits for both watermarks, so a silent profile table holds back every row until its partitions are idle",
		"b=purchases", "f=profiles", "j=join").
		Bar("b", 0, 100, Blue, "events, the watermark rises").
		Bar("f", 0, 12, Orange, "").Step(1, "f", 16, Red, ">silent: its watermark stands still").
		Step(2, "j", 16, Red, "").Bar("j", 20, 66, Red, "holds everything back").
		Step(3, "f", 70, Green, ">idle").Step(4, "j", 70, Green, "").Bar("j", 74, 100, Green, "emits rows")
}

func l11Upsert() *Fig {
	return NewMap("l11-upsert", "Without upsert mode every change becomes another row; with it, a delete file removes the earlier row with the same key",
		"# Only data files", "a=files", "# With a key and upsert", "b=files").
		Log("a", 0, Cell{"Fox, level 3", Blue}, Cell{"Fox, level 4", Blue}).Step(1, "a", 60, Red, "=Fox is there twice").
		Log("b", 0, Cell{"Fox, level 3", Gray}, Cell{"delete: Fox", Orange}, Cell{"Fox, level 4", Green}).Step(2, "b", 60, Green, "=Fox once, level 4")
}

func l11Commit() *Fig {
	return New("l11-commit", "The sink writes files all the time, but readers see them only after the checkpoint that commits them; without checkpoints they never do",
		"s=sink", "t=table", "n=table|no checkpoints").
		Bar("s", 0, 30, Blue, "writes files").Step(1, "s", 34, Green, "checkpoint").Bar("s", 38, 68, Blue, "writes files").Note("s", 73, "checkpoint").
		Arrow("s", 34, "t", 38, Green).Step(2, "t", 40, Green, "").Bar("t", 44, 72, Green, "snapshot 1").Arrow("s", 72, "t", 75, Green).Bar("t", 76, 100, Green, "snapshot 2").
		Step(3, "n", 3, Red, "").Bar("n", 7, 100, Red, "no rows, however many files there are")
}

func l11OneReader() *Fig {
	return NewMap("l11-one-reader", "Two jobs need two replication slots, and the database keeps its log for the slower one; one job with two tables needs one",
		"# A job per table", "a=slots", "b=database log",
		"# One job, two tables", "c=slot", "d=database log").
		Bar("a", 0, 22, Blue, "job 1: here").Bar("a", 23, 45, Red, "job 2: behind").
		Step(1, "b", 3, Red, "").Bar("b", 7, 84, Red, "kept for job 2, on the database's disk").
		Bar("c", 0, 22, Green, "one job: here").Step(2, "d", 3, Green, "").Bar("d", 7, 22, Green, "short")
}
