package io.github.hectorvent.floci.services.scheduler;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.AwsException;
import io.github.hectorvent.floci.core.storage.StorageBackend;
import io.github.hectorvent.floci.core.storage.StorageFactory;
import io.github.hectorvent.floci.services.eventbridge.EventBridgeInvoker;
import io.github.hectorvent.floci.services.eventbridge.RuleScheduler;
import io.github.hectorvent.floci.services.eventbridge.model.Target;
import io.github.hectorvent.floci.services.scheduler.model.Schedule;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@ApplicationScoped
public class SchedulerService {

    private static final Logger LOG = Logger.getLogger(SchedulerService.class);

    private final StorageBackend<String, Schedule> scheduleStore;
    private final EmulatorConfig config;
    private final RuleScheduler ruleScheduler;
    private final EventBridgeInvoker invoker;

    @Inject
    public SchedulerService(StorageFactory storageFactory, EmulatorConfig config,
                            RuleScheduler ruleScheduler, EventBridgeInvoker invoker) {
        this.scheduleStore = storageFactory.create("scheduler", "scheduler-schedules.json",
                new TypeReference<Map<String, Schedule>>() {});
        this.config = config;
        this.ruleScheduler = ruleScheduler;
        this.invoker = invoker;
    }

    @PostConstruct
    void init() {
        scheduleStore.keys().forEach(key -> {
            scheduleStore.get(key).ifPresent(schedule -> {
                String region = key.substring(0, key.indexOf('/'));
                startIfEnabled(schedule, region);
            });
        });
        LOG.infov("Scheduler initialized, {0} schedule(s) restored", ruleScheduler.getActiveSchedulerCount());
    }

    @PreDestroy
    void shutdown() {
        scheduleStore.keys().forEach(key ->
            scheduleStore.get(key).ifPresent(s -> ruleScheduler.stopScheduler(s.getArn()))
        );
    }

    public Schedule createSchedule(Schedule schedule, String region) {
        String name = schedule.getName();
        if (name == null || name.isBlank()) {
            throw new AwsException("ValidationException", "Name is required.", 400);
        }
        if (scheduleStore.get(scheduleKey(name, region)).isPresent()) {
            throw new AwsException("ConflictException",
                    "Schedule " + name + " already exists.", 409);
        }

        double now = Instant.now().getEpochSecond();
        schedule.setArn(buildArn(name, region));
        schedule.setCreationDate(now);
        schedule.setLastModificationDate(now);
        scheduleStore.put(scheduleKey(name, region), schedule);
        startIfEnabled(schedule, region);
        return schedule;
    }

    public Schedule getSchedule(String name, String region) {
        return scheduleStore.get(scheduleKey(name, region))
                .orElseThrow(() -> new AwsException("ResourceNotFoundException",
                        "Schedule " + name + " does not exist.", 404));
    }

    public Schedule updateSchedule(Schedule schedule, String region) {
        String name = schedule.getName();
        Schedule existing = getSchedule(name, region);

        schedule.setArn(existing.getArn());
        schedule.setCreationDate(existing.getCreationDate());
        schedule.setLastModificationDate(Instant.now().getEpochSecond());
        scheduleStore.put(scheduleKey(name, region), schedule);

        ruleScheduler.stopScheduler(schedule.getArn());
        startIfEnabled(schedule, region);
        return schedule;
    }

    public void deleteSchedule(String name, String region) {
        Schedule schedule = getSchedule(name, region);
        ruleScheduler.stopScheduler(schedule.getArn());
        scheduleStore.delete(scheduleKey(name, region));
    }

    public List<Schedule> listSchedules(String region) {
        String prefix = region + "/";
        return scheduleStore.scan(key -> key.startsWith(prefix));
    }

    private void startIfEnabled(Schedule schedule, String region) {
        if (!"ENABLED".equals(schedule.getState())
                || schedule.getScheduleExpression() == null
                || schedule.getScheduleExpression().isBlank()) {
            return;
        }
        ruleScheduler.startScheduler(
                schedule.getArn(),
                schedule.getScheduleExpression(),
                () -> tickSchedule(schedule.getName(), region)
        );
    }

    private void tickSchedule(String name, String region) {
        Schedule schedule = scheduleStore.get(scheduleKey(name, region)).orElse(null);
        if (schedule == null || !"ENABLED".equals(schedule.getState())) {
            return;
        }
        Schedule.Target target = schedule.getTarget();
        if (target == null || target.getArn() == null) {
            return;
        }
        String payload = target.getInput() != null ? target.getInput() : "{}";
        try {
            invoker.invokeTarget(
                    new Target(null, target.getArn(), payload, null),
                    payload, region);
        } catch (Exception e) {
            LOG.warnv("Scheduler failed to invoke target for {0}: {1}", name, e.getMessage());
        }
    }

    private String scheduleKey(String name, String region) {
        return region + "/" + name;
    }

    private String buildArn(String name, String region) {
        return "arn:aws:scheduler:" + region + ":" + config.defaultAccountId()
                + ":schedule/default/" + name;
    }
}
