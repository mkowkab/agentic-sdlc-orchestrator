package com.shortener.app;

import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.ItemWriter;
import org.springframework.batch.item.support.ListItemReader;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.Clock;
import java.util.List;

@Configuration
public class ExpiredLinkBatchConfig {

    @Bean
    public Job expireLinksJob(JobRepository jobRepository, Step expireLinksStep) {
        return new JobBuilder("expireLinksJob", jobRepository)
                .start(expireLinksStep)
                .build();
    }

    @Bean
    @StepScope
    public ItemReader<ShortLinkEntity> expiredLinksReader(ShortLinkRepository repository, Clock clock) {
        return new ItemReader<>() {
            private ListItemReader<ShortLinkEntity> delegate;

            @Override
            public ShortLinkEntity read() {
                if (delegate == null) {
                    List<ShortLinkEntity> expired = repository
                            .findByExpiresAtBeforeAndExpiredArchiveFlagFalse(clock.instant());
                    delegate = new ListItemReader<>(expired);
                }
                return delegate.read();
            }
        };
    }

    @Bean
    public Step expireLinksStep(
            JobRepository jobRepository,
            PlatformTransactionManager txManager,
            ItemReader<ShortLinkEntity> expiredLinksReader,
            ShortLinkRepository repository
    ) {
        ItemProcessor<ShortLinkEntity, ShortLinkEntity> processor = item -> {
            item.setExpiredArchiveFlag(true);
            return item;
        };
        ItemWriter<ShortLinkEntity> writer = repository::saveAll;

        return new StepBuilder("expireLinksStep", jobRepository)
                .<ShortLinkEntity, ShortLinkEntity>chunk(50, txManager)
                .reader(expiredLinksReader)
                .processor(processor)
                .writer(writer)
                .build();
    }
}
