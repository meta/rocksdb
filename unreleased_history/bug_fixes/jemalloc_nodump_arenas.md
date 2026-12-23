Fixed a bug in which `NewJemallocNodumpAllocator()` with `JemallocAllocatorOptions::num_arenas` greater than 1 used only about half of the arenas (only one when `num_arenas` is 2).
