package com.hsn;

import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RBlockingQueue;
import org.redisson.api.RDelayedQueue;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.BaseCodec;
import org.redisson.client.codec.LongCodec;
import org.redisson.client.protocol.Decoder;
import org.redisson.client.protocol.Encoder;
import org.redisson.codec.TypedJsonJacksonCodec;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class TestRunner implements ApplicationRunner {
    @Resource
    private RedissonClient redissonClient;

    @Override
    public void run(ApplicationArguments args) throws Exception {
        consumerQueue("test_v2");

//

        transferData();

        consumerQueue("test");

    }

    protected void transferData() throws Exception {
        String queueName = "{test}";

        // 尝试使用 ByteArrayCodec 来处理原始字节数据
        RScript script = redissonClient.getScript(new BaseCodec() {
            int count = 0;

            @Override
            public Decoder<Object> getValueDecoder() {
                return (buf, state) -> {
                    Object result;
                    if (count % 2 == 0) {
                        result = LongCodec.INSTANCE.getValueDecoder().decode(buf, state);
                    } else {
                        result = new TypedJsonJacksonCodec(TestData.class).getValueDecoder().decode(buf, state);
                    }
                    count++;
                    return result;
                };
            }

            @Override
            public Encoder getValueEncoder() {
                return null;
            }
        });

        String luaScript =
                "local result = {}; " +
                        "local items = redis.call('lrange', KEYS[1], 0, -1); " +
                        "for i, v in ipairs(items) do " +
                        "    local timeout = redis.call('zscore', KEYS[2], v); " +
                        "    local randomId, value = struct.unpack('dLc0', v); " +
                        "    table.insert(result, timeout); " +  // 确保timeout作为字符串返回
                        "    table.insert(result, value); " +  // value已经是解包后的字符串
                        "end; " +
                        "return result; ";

        List<Object> result = script.eval(
                RScript.Mode.READ_ONLY,
                luaScript,
                RScript.ReturnType.MULTI,
                List.of("redisson_delay_queue:" + queueName, "redisson_delay_queue_timeout:" + queueName)
        );

        log.info("Script result size: {}, raw result: {}", result.size(), result);

        //将数据写入新的队列

        RDelayedQueue<Object> delayedQueue = redissonClient.getDelayedQueue(
                redissonClient.getBlockingQueue("test_v2", new TypedJsonJacksonCodec(TestData.class))
        );

        for (int i = 0; i < result.size(); i += 2) {
            Long timeout = (Long) result.get(i);

            Object data = result.get(i + 1);
            long delay = timeout - System.currentTimeMillis();
            if (delay < 0) {
                log.warn("{} 数据已过期 : {}", queueName, data);
                continue;
            }

            delayedQueue.offer(data, delay, TimeUnit.MILLISECONDS);
        }

        //删除旧队列
        redissonClient.getKeys().delete("redisson_delay_queue:" + queueName, "redisson_delay_queue_timeout:" + queueName);
    }


    protected void consumerQueue(String queueName) {
        RBlockingQueue<TestData> blockingQueue = redissonClient.getBlockingQueue(queueName);
        //这行不能去，用来验证delayedQueue的数据结果是否正确
        RDelayedQueue<TestData> delayedQueue = redissonClient.getDelayedQueue(blockingQueue);
        blockingQueue.subscribeOnElements(data -> {
            log.info("{} 收到到期数据 : {}", queueName, data);
        });

        log.info("start {} consumer", queueName);

    }
}
