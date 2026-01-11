package com.hsn;

import jakarta.annotation.Resource;
import org.redisson.api.RDelayedQueue;
import org.redisson.api.RedissonClient;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class TestRunner implements ApplicationRunner {
    @Resource
    private RedissonClient redissonClient;

    @Override
    public void run(ApplicationArguments args) throws Exception {
        for (int i = 1; i < 20; i++) {
            RDelayedQueue<TestData> delayedQueue = redissonClient.getDelayedQueue(
                    redissonClient.getBlockingQueue("test")
            );
            TestData data = new TestData();
            long offset = i * 20_000L;
            data.setId(offset);
            delayedQueue.offer(data, offset, TimeUnit.MILLISECONDS);
        }

    }
}
