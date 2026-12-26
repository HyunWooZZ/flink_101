package figures

func l1KeyBy() *Fig {
	return NewMap("l1-keyby", "Without a key a player's events are spread over the tasks and each counts a part; keyBy sends them all to one task",
		"# Records go to any task", "a0=count[0]", "a1=count[1]",
		"# After keyBy(player)", "b0=count[0]", "b1=count[1]").
		Log("a0", 0, Cell{"Fox", Blue}, Cell{"Owl", Orange}, Cell{"Fox", Blue}).Step(1, "a0", 34, Red, "=Fox has 2").
		Log("a1", 0, Cell{"Owl", Orange}, Cell{"Fox", Blue}).Step(2, "a1", 34, Red, "=Fox has 1").
		Log("b0", 0, Cell{"Fox", Blue}, Cell{"Fox", Blue}, Cell{"Fox", Blue}).Step(3, "b0", 34, Green, "=Fox has 3").
		Log("b1", 0, Cell{"Owl", Orange}, Cell{"Owl", Orange}).Step(4, "b1", 34, Green, "=Owl has 2")
}

func l2Watermark() *Fig {
	return New("l2-watermark", "The watermark stays four seconds behind the newest event; the window from 0 to 10 closes when it reaches 10, and an event for it that comes later is dropped",
		"e=events|as they arrive", "m=watermark", "w=window 0 to 10").
		Log("e", 0, Cell{"9", Blue}).Log("e", 18, Cell{"12", Orange}).Log("e", 36, Cell{"8", Blue}).Log("e", 56, Cell{"14", Orange}).Log("e", 82, Cell{"7", Red}).
		Bar("m", 2, 17, Gray, "5").Bar("m", 20, 55, Gray, "8").Bar("m", 60, 100, Green, "10").
		Bar("w", 0, 58, Blue, "open").
		Step(1, "e", 26, Orange, ">newest: 12").Step(2, "e", 44, Blue, ">late, but in time").
		Step(3, "w", 62, Green, "_closes: 9 and 8").Step(4, "e", 90, Red, "too late")
}

func l2Idle() *Fig {
	return New("l2-idle", "A task takes the smallest watermark of its partitions, so one silent partition holds back every window until it is marked as idle",
		"p0=partition 0", "p1=partition 1", "p2=partition 2", "t=the task's|watermark").
		Bar("p0", 0, 100, Blue, "events").Bar("p1", 0, 100, Blue, "events").
		Bar("p2", 0, 22, Blue, "events").Step(1, "p2", 26, Red, ">silent").
		Bar("t", 0, 22, Green, "rises").Step(2, "t", 26, Red, "").Bar("t", 29, 64, Red, "stands still: 20:00:12").
		Step(3, "p2", 68, Green, ">marked as idle").
		Step(4, "t", 68, Green, "").Bar("t", 72, 100, Green, "rises again")
}

func l3Sessions() *Fig {
	return New("l3-sessions", "Three sessions of one player with a gap of 15 seconds; an event that arrives late at second 30 makes the second session longer",
		"e=events", "s=sessions", "l=with a late|event at 30").
		Ticks("e", 0, 6, 2, Blue).Ticks("e", 14, 14.1, 2, Blue).Ticks("e", 47, 55, 2, Blue).Ticks("e", 82, 82.1, 2, Blue).
		Step(1, "s", 2, Blue, "").Bar("s", 5, 32, Blue, "0 to 27").
		Step(2, "s", 44, Blue, "").Bar("s", 47, 73, Blue, "40 to 62").Bar("s", 82, 100, Blue, "70 to 85").
		Step(3, "e", 35, Red, "late: 30").
		Bar("l", 5, 32, Blue, "0 to 27").Step(4, "l", 35, Red, "").Bar("l", 38, 73, Orange, "30 to 62: grows").Bar("l", 82, 100, Blue, "70 to 85")
}

func l3Lateness() *Fig {
	return New("l3-lateness", "The watermark decides when a window fires first; allowed lateness decides how long late events still correct it",
		"e=events", "w=window", "r=results").
		Bar("w", 0, 26, Gray, "waits, bound 2 s").Step(1, "w", 30, Green, "").Bar("w", 34, 78, Blue, "fired, and still there: 40 s").Step(4, "w", 82, Red, "_gone").
		Arrow("w", 30, "r", 33, Green).Note("r", 36, "_>first result").
		Step(2, "e", 50, Orange, "late event").Arrow("e", 50, "w", 54, Orange).
		Arrow("w", 58, "r", 62, Green).Step(3, "r", 64, Green, "_>corrected result").
		Step(5, "e", 92, Red, "<too late: dropped")
}
