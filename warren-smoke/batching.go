package warrensmoke

// BatchesNeeded reports how many batches of up to ten events are needed for eventCount.
func BatchesNeeded(eventCount int) int {
	return eventCount / 10
}

// Warren live review fixture.
