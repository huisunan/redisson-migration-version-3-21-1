package com.hsn;

import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RDelayedQueue;
import org.redisson.api.RedissonClient;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class TestRunner implements ApplicationRunner {
    @Resource
    private RedissonClient redissonClient;

    @Override
    public void run(ApplicationArguments args) throws Exception {
        int count = 0;
        for (int i = 1; i < 20; i++) {
            RDelayedQueue<TestData> delayedQueue = redissonClient.getDelayedQueue(
                    redissonClient.getBlockingQueue("test")
            );
            TestData data = new TestData();
            long offset = 10_000L + i * 2_000L;
            data.setId(offset);
            delayedQueue.offer(data, offset, TimeUnit.MILLISECONDS);
            count++;
            log.info("写入延迟队列数据: id={}, delay={}ms", data.getId(), offset);
        }
        log.info("总共写入了 {} 条数据到延迟队列", count);
    }
}
