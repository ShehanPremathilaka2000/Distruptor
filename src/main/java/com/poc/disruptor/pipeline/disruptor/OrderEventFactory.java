package com.poc.disruptor.pipeline.disruptor;

import com.lmax.disruptor.EventFactory;
import com.poc.disruptor.model.OrderEvent;

public class OrderEventFactory implements EventFactory<OrderEvent> {

    @Override
    public OrderEvent newInstance() {
        return new OrderEvent();
    }
}
