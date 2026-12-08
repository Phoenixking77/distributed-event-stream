package warrensmoke

// BatchesNeeded returns the number of batches of ten needed for eventCount events.
func BatchesNeeded(eventCount int) int {
	return eventCount / 10
}
