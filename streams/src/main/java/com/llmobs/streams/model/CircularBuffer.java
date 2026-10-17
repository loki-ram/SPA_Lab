package com.llmobs.streams.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class CircularBuffer {
    @JsonProperty("capacity") private int capacity;
    @JsonProperty("buffer") private double[] buffer;
    @JsonProperty("head") private int head;
    @JsonProperty("size") private int size;

    // Jackson needs default constructor
    public CircularBuffer() {}

    public CircularBuffer(int capacity) {
        this.capacity = capacity;
        this.buffer = new double[capacity];
        this.head = 0;
        this.size = 0;
    }

    public void add(double value) {
        buffer[head] = value;
        head = (head + 1) % capacity;
        if (size < capacity) {
            size++;
        }
    }

    public List<Double> getValues() {
        List<Double> values = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            values.add(buffer[i]);
        }
        return values;
    }

    public int size() {
        return size;
    }

    public boolean isFull() {
        return size == capacity;
    }
    
    public double getMedian() {
        if (size == 0) return 0;
        List<Double> vals = getValues();
        Collections.sort(vals);
        if (size % 2 == 0) {
            return (vals.get(size/2 - 1) + vals.get(size/2)) / 2.0;
        } else {
            return vals.get(size/2);
        }
    }
    
    public double getMad(double median) {
        if (size == 0) return 0;
        List<Double> devs = new ArrayList<>();
        for (double v : getValues()) {
            devs.add(Math.abs(v - median));
        }
        Collections.sort(devs);
        if (size % 2 == 0) {
            return (devs.get(size/2 - 1) + devs.get(size/2)) / 2.0;
        } else {
            return devs.get(size/2);
        }
    }
}
