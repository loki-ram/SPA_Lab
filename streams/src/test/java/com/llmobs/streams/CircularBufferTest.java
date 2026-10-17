package com.llmobs.streams;

import com.llmobs.streams.model.CircularBuffer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class CircularBufferTest {
    @Test
    public void testBuffer() {
        CircularBuffer cb = new CircularBuffer(5);
        for (int i = 1; i <= 5; i++) cb.add(i);
        assertEquals(5, cb.size());
        assertEquals(3.0, cb.getMedian());
        
        cb.add(6);
        assertEquals(5, cb.size());
        assertEquals(4.0, cb.getMedian());
    }
}
