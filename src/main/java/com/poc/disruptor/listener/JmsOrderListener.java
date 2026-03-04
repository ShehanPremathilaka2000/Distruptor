package com.poc.disruptor.listener;

import com.poc.disruptor.config.ArtemisConfig;
import com.poc.disruptor.model.OrderMessage;
import com.poc.disruptor.pipeline.PipelineRegistry;
import jakarta.jms.BytesMessage;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * MDB equivalent: consumes messages from the JMS queue and submits to the active pipeline.
 */
@Component
public class JmsOrderListener {

    private static final Logger log = LoggerFactory.getLogger(JmsOrderListener.class);

    private final PipelineRegistry pipelineRegistry;

    public JmsOrderListener(PipelineRegistry pipelineRegistry) {
        this.pipelineRegistry = pipelineRegistry;
    }

    @JmsListener(destination = ArtemisConfig.ORDER_QUEUE)
    public void onMessage(Message message) {
        try {
            OrderMessage orderMessage = toOrderMessage(message);
            pipelineRegistry.submit(orderMessage);
        } catch (JMSException e) {
            log.error("Failed to process JMS message", e);
        }
    }

    private static OrderMessage toOrderMessage(Message message) throws JMSException {
        String orderId = message.getJMSMessageID() != null
                ? message.getJMSMessageID()
                : "id-" + System.nanoTime();
        byte[] payload = new byte[0];
        if (message instanceof BytesMessage bm) {
            long length = bm.getBodyLength();
            if (length > 0 && length <= Integer.MAX_VALUE) {
                payload = new byte[(int) length];
                bm.readBytes(payload);
            }
        }
        return new OrderMessage(orderId, payload);
    }
}
