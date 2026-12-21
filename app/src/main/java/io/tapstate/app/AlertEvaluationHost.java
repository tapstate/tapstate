package io.tapstate.app;

import io.tapstate.core.alerting.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.MetricPoint;
import io.tapstate.spi.store.AlertStore;
import java.time.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Driver-free evaluation commands over the original CONFIG store. External IO precedes these commands. */
final class AlertEvaluationHost {
    enum Result { ACCEPTED, IGNORED, BUSY, CONFLICT }
    record Binding(AlertConfiguration.Rule definition, AlarmKey.Resource resource, String producer,
            long sourceBindingRevision, Runnable requireCurrent, java.util.function.Supplier<AlertStore.EvaluationProof> proof,String domainToken) {
        Binding(AlertConfiguration.Rule definition,AlarmKey.Resource resource,String producer,long revision,Runnable current,java.util.function.Supplier<AlertStore.EvaluationProof> proof){this(definition,resource,producer,revision,current,proof,null);}
        Binding(AlertConfiguration.Rule definition,AlarmKey.Resource resource,String producer,long revision,Runnable current,String domain){this(definition,resource,producer,revision,current,domain==null?()->null:()->AlertStore.EvaluationProof.operation(current),domain);}
        Binding(AlertConfiguration.Rule definition, AlarmKey.Resource resource, String producer,long revision,Runnable current){this(definition,resource,producer,revision,current,()->null);}
        Binding { Objects.requireNonNull(definition); Objects.requireNonNull(resource); Objects.requireNonNull(producer); Objects.requireNonNull(requireCurrent);Objects.requireNonNull(proof); }
        AlarmKey key() { return new AlarmKey(definition.header().identity().scope(), resource,
                definition.typeId(), domainToken==null?definition.header().identity().incarnation()
                        :AlertOperationDomain.qualifier(definition.header().identity().incarnation(),domainToken)); }
    }
    private record Previous(AlertRule rule, MetricPoint point) { }
    private final AlertStore store;
    private AlertNotificationPlanner planner;
    AlertEvaluationHost withPlanner(AlertNotificationPlanner planner){this.planner=Objects.requireNonNull(planner);return this;}
    private AlertStore.Outcome persist(AlertStore.Commit commit){return planner==null?store.commit(commit):planner.accept(commit);}
    private final AlarmTypeCatalog catalog;
    private final AlertChannelPolicy.Deployment deployment;
    private final Clock clock;
    private final String owner;
    private final Map<AlarmKey, Previous> points = new ConcurrentHashMap<>();
    private final AlertIntent.Policy policy;
    private final AlertStore.ReadAccess read;

    AlertEvaluationHost(AlertStore store, AlarmTypeCatalog catalog, AlertChannelPolicy.Deployment deployment,
            Clock clock, String owner, Runnable active) {
        this(store,catalog,deployment,clock,owner,active,AlertRetentionPolicy.defaults(deployment));
    }
    AlertEvaluationHost(AlertStore store,AlarmTypeCatalog catalog,AlertChannelPolicy.Deployment deployment,
            Clock clock,String owner,Runnable active,AlertRetentionPolicy retention) {
        if(retention.deployment()!=deployment)throw new TapstateException(AlertError.INVALID_CONFIGURATION,Map.of("field","retention","reason","foreign-deployment"),null);
        this.store = Objects.requireNonNull(store); this.catalog = Objects.requireNonNull(catalog);
        this.deployment = Objects.requireNonNull(deployment); this.clock = Objects.requireNonNull(clock);
        this.owner = Objects.requireNonNull(owner);
        this.policy = AlertIntent.Policy.capture(retention);
        this.read = new AlertStore.ReadAccess(true, Set.of(), active);
    }

    AlertRetentionPolicy retentionPolicy(){return policy.value();}

    Result accept(Binding binding, long sequence, AlertInput input) {
        return accept(binding, sequence, input, false, Optional.empty());
    }

    Result accept(Binding binding, long sequence, AlertInput input, boolean stateLoaded,
            Optional<AlertStore.Stored<AlertStateRecord.Head>> cachedState) {
        binding.requireCurrent().run();
        var definition = binding.definition().validated(catalog);
        if (!(input instanceof AlertInput.Discontinuity)
                && ((definition.metric()!=null)!=(input instanceof AlertInput.Metric)
                || BuiltinAlarmTypes.SRS_LOG_GAP.equals(definition.typeId()) != (input instanceof AlertInput.SrsGap)
                || CacheRtt.TYPE.equals(definition.typeId()) != (input instanceof AlertInput.CacheLatency)
                || definition.typeId().equals("pipeline.observation-stale")!=(input instanceof AlertInput.Freshness))) {
            throw new TapstateException(AlertError.INVALID_CONFIGURATION,Map.of("field","alertInput","reason","provider-type-mismatch"),null);
        }
        if (!definition.header().active() || !definition.enabled()) {
            return end(binding.key(), AlertSnapshot.EndReason.DISABLED, binding.requireCurrent());
        }
        if (!definition.matches(binding.key()) || input.observedAt() == null
                || input.observedAt().isBefore(definition.header().updatedAt())) return Result.IGNORED;
        for (int retry = 0; retry < 3; retry++) {
            binding.requireCurrent().run();
            Instant now = clock.instant();
            var retained = retry == 0 && stateLoaded ? cachedState : store.state(binding.key(), read);
            if(stateLoaded && !(input instanceof AlertInput.Freshness))sequence=retained.map(v->Math.incrementExact(v.value().snapshot().lastSequence())).orElse(0L);
            var before = retained.map(AlertStore.Stored::value).orElse(null);
            if (before != null && before.retiredAt() != null) return Result.IGNORED;
            if(input instanceof AlertInput.Operational op && op.domainToken()!=null) {
                if(!Objects.equals(binding.domainToken(),op.domainToken()) || !AlertOperationDomain.supported(binding.key()))return Result.IGNORED;
                if(before==null && op.succeeded())return Result.IGNORED;
            }
            AlertOwnership ownership = ownership(before, now);
            if (ownership == null) return Result.BUSY;
            AlertRule rule = rule(binding, before);
            if (before != null && !rule.equals(before.snapshot().rule())) {
                var replaced = AlertLifecycle.replace(before.snapshot(), rule, now);
                var after = head(binding, before, replaced, ownership, null, null,input instanceof AlertInput.Operational);
                if(before.binding().sourceBindingRevision()!=binding.sourceBindingRevision()
                        || !before.snapshot().rule().producerIncarnation().equals(binding.producer()))
                    after=new AlertStateRecord.Head(after.snapshot(),after.deployment(),after.owner(),after.retiredAt(),after.summariesHandedOff(),after.episode(),after.binding(),null,after.validationFault());
                var outcome = commit(retained, before, after, replaced, null, binding);
                if (outcome == AlertStore.Outcome.CONFLICT) continue;
                points.remove(binding.key());
                continue;
            }
            AlertSnapshot original = before == null ? AlertSnapshot.initial(rule) : before.snapshot();
            AlertUpdate update;
            AlertSignal signal = null;
            MetricPoint point = null;
            AlarmDiagnostics.SafeTrace trace = null;
            OperationalEvidence operation = before == null ? null : before.operationalEvidence();
            ValidationFaultEvidence validation = before == null ? null : before.validationFault();
            if (input instanceof AlertInput.Discontinuity
                    || input instanceof AlertInput.CacheLatency sample && sample.medianNanos() == null) {
                update = AlertLifecycle.discontinuity(original, now);
            } else {
                AlertSignal.Condition condition;
                AlarmSeverity severity = definition.effectiveSeverity(catalog);
                Instant observed = input.observedAt();
                if (input instanceof AlertInput.Validation fact) {
                    if (!BuiltinAlarmTypes.VALIDATION_FAILED.equals(rule.key().typeId())
                            || !fact.task().resource().equals(rule.key().resource())) return Result.IGNORED;
                    var next = fact.apply(validation);
                    if (next == null || (fact.completed() ? original.status() != AlertSnapshot.Status.FIRING
                            : next.equals(validation) && !repeatsPendingValidation(original, next, fact))) return Result.IGNORED;
                    validation=next;
                    condition=fact.completed()?AlertSignal.Condition.GOOD:AlertSignal.Condition.BAD;
                } else if (input instanceof AlertInput.SrsGap gap) {
                    condition = AlertSignal.Condition.BAD;
                    trace = gap.trace();
                } else if (input instanceof AlertInput.Conditions c) {
                    condition = AlertConditionGroup.evaluate(c.operator(), c.values()); trace = c.trace();
                } else if (input instanceof AlertInput.CacheLatency sample) {
                    if (sample.newPublisher() || before != null && !owner.equals(before.owner().ownerId())) {
                        // The binding remains the same. Only its evidence continuity is reset on handoff.
                        original = AlertLifecycle.discontinuity(original, now).snapshot();
                    }
                    var millis = CacheRttEvidence.milliseconds(sample.medianNanos());
                    condition = millis.compareTo(definition.parameters().get(CacheRtt.WARNING)) > 0
                            ? AlertSignal.Condition.BAD : AlertSignal.Condition.GOOD;
                    boolean major = millis.compareTo(definition.parameters().get(CacheRtt.MAJOR)) > 0;
                    var previous = original.status() == AlertSnapshot.Status.FIRING
                            ? CacheRttEvidence.read(before.episode()) : Map.<String, Object>of();
                    if (definition.severityOverride() == null) {
                        severity = major ? AlarmSeverity.MAJOR : CacheRttEvidence.autoSeverity(previous);
                    }
                    trace = CacheRttEvidence.trace(sample, definition, previous, major);
                } else if (input instanceof AlertInput.Operational op) {
                    trace = op.trace();
                    if (original.lastObservedAt() != null && !observed.isAfter(original.lastObservedAt())) return Result.IGNORED;
                    if (observed.isAfter(now) || observed.plus(rule.maxAge()).isBefore(now)) return Result.IGNORED;
                    if (operation == null && original.status() == AlertSnapshot.Status.FIRING) {
                        throw new TapstateException(AlertError.INVALID_CONFIGURATION,
                                Map.of("field","operationalEvidence","reason","missing-original-capabilities"),null);
                    }
                    if (operation != null && !operation.bindingDigest().equals(op.bindingDigest())) return Result.IGNORED;
                    if (operation != null && operation.failedCapabilities() != 0 && op.succeeded()
                            && (operation.failedCapabilities() & (1 << op.capability().ordinal())) == 0) return Result.IGNORED;
                    operation = (operation == null ? new OperationalEvidence(op.bindingDigest(),0,op.domainToken()==null?1:2) : operation)
                            .observe(op.capability(),op.succeeded());
                    condition = operation.condition();
                } else if (input instanceof AlertInput.Freshness f) {
                    condition = ObservationFreshness.evaluate(f.expected(), f.expectedSince(), f.lastPublication(),
                            f.observedAt(), f.startupGrace(), f.maxAge());
                } else {
                    var metric = (AlertInput.Metric) input;
                    if (definition.metric() == null) throw new IllegalArgumentException("metric input requires a metric definition");
                    Previous previous = original.lastSequence() == sequence - 1 ? points.get(binding.key()) : null;
                    var reading = ObservationMetricInput.evaluate(rule, definition.metric(),
                            new ObservationMetricInput.Publication(rule, sequence, metric.observation()),
                            new ObservationMetricInput.Budget(4096, 65536),
                            previous != null && previous.rule().equals(rule) ? previous.point() : null,
                            original.status() == AlertSnapshot.Status.FIRING, definition.effectiveSeverity(catalog), now);
                    if (reading.status() != ObservationMetricInput.Status.READY) {
                        if(reading.status()==ObservationMetricInput.Status.BINDING_MISMATCH)return Result.IGNORED;
                        update = AlertLifecycle.discontinuity(original, now);
                        var outcome = commit(retained, before, head(binding, before, update, ownership, null, null,input instanceof AlertInput.Operational),
                                update, null, binding);
                        points.remove(binding.key());
                        if (outcome == AlertStore.Outcome.CONFLICT) continue;
                        throw new TapstateException(AlertError.INVALID_CONFIGURATION,
                                Map.of("field", "alertInput", "reason", reading.status().name()), null);
                    }
                    condition = reading.signal().condition(); observed = reading.signal().observedAt(); point = reading.point();
                }
                signal = new AlertSignal(rule.key(), rule.revision(), rule.generation(), rule.producerIncarnation(),
                        sequence, observed, condition, severity);
                update = AlertLifecycle.evaluate(original, signal, now);
                if (input instanceof AlertInput.Validation && validation != null) {
                    update = timestampValidationFault(update, validation.firstOccurredAt());
                }
            }
            if (update.ignored()) return Result.IGNORED;
            var after = head(binding, before, update, ownership, signal, trace,input instanceof AlertInput.Operational);
            after = new AlertStateRecord.Head(after.snapshot(),after.deployment(),after.owner(),after.retiredAt(),
                    after.summariesHandedOff(),withBusinessFields(after.episode(), validation, input),after.binding(),operation,validation);
            var outcome = commit(retained, before, after, update, signal, binding);
            if (outcome == AlertStore.Outcome.CONFLICT) continue;
            if (input instanceof AlertInput.Discontinuity) points.remove(binding.key());
            if (point != null && point.observedAt().equals(after.snapshot().lastObservedAt())) {
                synchronized(points){
                    if (!points.containsKey(binding.key()) && points.size() >= 8192) throw new TapstateException(AlertError.INVALID_CONFIGURATION,
                            Map.of("field","metricPredecessors","reason","capacity"),null);
                    points.put(binding.key(), new Previous(rule, point));
                }
            }
            return Result.ACCEPTED;
        }
        return Result.CONFLICT;
    }

    private static boolean repeatsPendingValidation(AlertSnapshot snapshot, ValidationFaultEvidence evidence,
            AlertInput.Validation input) {
        return (snapshot.status() == AlertSnapshot.Status.PENDING || snapshot.status() == AlertSnapshot.Status.CLEAR)
                && evidence.occurrences().contains(input.occurrence())
                && input.sequence() > evidence.recoveredBy();
    }

    /** Only a complete, validated CONFIG snapshot may terminate definitions no longer enabled. */
    void reconcileRules(List<AlertConfiguration.Rule> definitions, List<AlertStore.Stored<AlertStateRecord.Head>> retained, Runnable current) {
        var byIdentity = new HashMap<AlertConfiguration.Identity, AlertConfiguration.Rule>();
        definitions.forEach(r -> byIdentity.put(r.header().identity(), r));
        for (var row : retained) {
            var head = row.value();
            if(head.binding()==null)throw new TapstateException(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE,
                    Map.of("id","alert-state","field","missing-original-binding"),null);
            if(head.retiredAt()!=null)continue;
            var rule = byIdentity.get(head.binding().ruleIdentity());
            if(!head.snapshot().enabled()&&rule!=null&&rule.header().active())continue;
            if (rule == null || !rule.matches(head.snapshot().rule().key())) {
                requireResult(end(head.snapshot().rule().key(), AlertSnapshot.EndReason.DISABLED, current,rule==null||!rule.header().active()));
            }
        }
    }

    Result tick(Binding binding) {
        return tick(binding, false, () -> store.state(binding.key(), read));
    }

    Result tick(Binding binding, Optional<AlertStore.Stored<AlertStateRecord.Head>> loaded) {
        return tick(binding, false, () -> loaded);
    }

    /** A freshly confirmed stopped intent is not a new lifecycle sample. */
    Result tickStoppedPipeline(Binding binding) {
        if (!binding.definition().typeId().equals("pipeline.failed") || binding.definition().metric() != null)
            throw new IllegalArgumentException("stopped housekeeping requires a pipeline failure rule");
        return tick(binding, true, () -> store.state(binding.key(), read));
    }

    Result tickStoppedPipeline(Binding binding, Optional<AlertStore.Stored<AlertStateRecord.Head>> loaded) {
        if (!binding.definition().typeId().equals("pipeline.failed") || binding.definition().metric() != null)
            throw new IllegalArgumentException("stopped housekeeping requires a pipeline failure rule");
        return tick(binding, true, () -> loaded);
    }

    private Result tick(Binding binding, boolean stopped,
            java.util.function.Supplier<Optional<AlertStore.Stored<AlertStateRecord.Head>>> firstRead) {
        for (int retry = 0; retry < 3; retry++) {
            binding.requireCurrent().run();
            var retained = retry == 0 ? firstRead.get() : store.state(binding.key(), read);
            if (retained.isEmpty()) return Result.IGNORED;
            var before = retained.orElseThrow().value();
            if (before.retiredAt() != null) return Result.IGNORED;
            if(!binding.definition().header().active()||!binding.definition().enabled())return end(binding.key(),AlertSnapshot.EndReason.DISABLED,binding.requireCurrent());
            Instant now = clock.instant();
            var ownership = ownership(before, now);
            if (ownership == null) return Result.BUSY;
            var currentRule=rule(binding,before);
            if(!currentRule.equals(before.snapshot().rule())){
                var replacement=AlertLifecycle.replace(before.snapshot(),currentRule,now);
                var outcome=commit(retained,before,head(binding,before,replacement,ownership,null,null),replacement,null,binding);
                if(outcome==AlertStore.Outcome.CONFLICT)continue;
                points.remove(binding.key());return Result.ACCEPTED;
            }
            var snapshot = before.snapshot();
            var timed = stopped && snapshot.quality() == AlertSnapshot.Quality.UNKNOWN
                    && snapshot.lastObservedAt() != null && !snapshot.lastObservedAt().isAfter(now)
                    ? new AlertUpdate(snapshot, List.of(), false) : AlertLifecycle.tick(snapshot, now);
            var episode=timed.snapshot().episode();
            var configuredSeverity = CacheRtt.TYPE.equals(binding.definition().typeId()) && binding.definition().severityOverride() == null
                    ? CacheRttEvidence.autoSeverity(CacheRttEvidence.read(before.episode())) : binding.definition().effectiveSeverity(catalog);
            var severity=now.isBefore(binding.definition().header().updatedAt()) || episode!=null&&now.isBefore(episode.firedAt())
                    || timed.snapshot().lastObservedAt()!=null&&timed.snapshot().lastObservedAt().isAfter(now)
                    ?new AlertUpdate(timed.snapshot(),List.of(),false)
                    :AlertLifecycle.severity(timed.snapshot(),configuredSeverity,now);
            var changes=new ArrayList<>(timed.transitions());changes.addAll(severity.transitions());
            var update=new AlertUpdate(severity.snapshot(),changes,false);
            if (update.snapshot().equals(before.snapshot())) return Result.IGNORED;
            var outcome = commit(retained, before, head(binding, before, update, ownership, null, null),
                    update, null, binding);
            if (outcome != AlertStore.Outcome.CONFLICT) return Result.ACCEPTED;
        }
        return Result.CONFLICT;
    }

    Result supersede(AlarmKey key,Runnable requireCurrent){return end(key,AlertSnapshot.EndReason.SUPERSEDED,requireCurrent,true);}
    Result end(AlarmKey key, AlertSnapshot.EndReason reason, Runnable requireCurrent) {
        return end(key,reason,requireCurrent,reason==AlertSnapshot.EndReason.RESOURCE_REMOVED);
    }
    private Result end(AlarmKey key, AlertSnapshot.EndReason reason, Runnable requireCurrent,boolean retire) {
        for (int retry = 0; retry < 3; retry++) {
            requireCurrent.run();
            var retained = store.state(key, read);
            if (retained.isEmpty()) return Result.IGNORED;
            var before = retained.orElseThrow().value();
            if (before.retiredAt()!=null||!before.snapshot().enabled()&&!retire) return Result.IGNORED;
            var ownership = ownership(before, clock.instant());
            if (ownership == null) return Result.BUSY;
            var update = AlertLifecycle.terminate(before.snapshot(), reason, clock.instant());
            var episode = before.episode() == null ? null : new AlertStateRecord.Episode(before.episode().originalBinding(),
                    update.snapshot().episode(), before.episode().policy(), before.episode().diagnostics(), before.episode().summariesHandedOff(),
                    before.episode().businessFields());
            var after = new AlertStateRecord.Head(update.snapshot(), deployment, ownership,
                    retire ? clock.instant() : before.retiredAt(),
                    before.summariesHandedOff(), episode, before.binding(),before.operationalEvidence(),before.validationFault());
            var changes = transitions(update, episode, policy);
            requireCurrent.run();
            var outcome = persist(new AlertStore.Commit(AlertStore.CommitKind.END,
                    new AlertStore.StateChange(retained.orElseThrow().revision(), before, after, changes, null), List.of(), List.of()));
            requireCurrent.run();
            if (outcome != AlertStore.Outcome.CONFLICT) { points.remove(key); return Result.ACCEPTED; }
        }
        return Result.CONFLICT;
    }
    static void requireResult(Result outcome){
        // Housekeeping belongs to the live owner; deferral does not accept a new observation.
        if(outcome==Result.CONFLICT)throw new TapstateException(AlertError.COMMAND_CONFLICT,Map.of(),null);
    }

    private AlertRule rule(Binding b, AlertStateRecord.Head before) {
        var r = b.definition();
        long generation = before == null ? 1 : before.snapshot().rule().generation();
        if (before != null && (!before.snapshot().rule().producerIncarnation().equals(b.producer())
                || before.snapshot().rule().revision() != r.evaluationRevision() || !before.snapshot().enabled()
                || !before.binding().ruleIdentity().equals(r.header().identity())
                || before.binding().sourceBindingRevision()!=b.sourceBindingRevision())) generation = Math.incrementExact(generation);
        return new AlertRule(b.key(), r.evaluationRevision(), generation, b.producer(),
                seconds(r, "trigger-for", 0), seconds(r, "resolve-for", 0),
                CacheRtt.TYPE.equals(r.typeId()) ? CacheRtt.MAX_AGE : structureInspection(r.typeId()) ? Duration.ofMinutes(65) : Duration.ofSeconds(15),
                CacheRtt.TYPE.equals(r.typeId()) ? CacheRtt.MAX_GAP : structureInspection(r.typeId()) ? Duration.ofMinutes(65) : Duration.ofSeconds(5));
    }
    static boolean structureInspection(String typeId) {
        return typeId.equals("cluster.config-structure-drift") || typeId.equals("cluster.cache-structure-drift");
    }
    static Duration seconds(AlertConfiguration.Rule r, String name, int fallback) {
        return Duration.ofSeconds(r.parameters().getOrDefault(name, java.math.BigDecimal.valueOf(fallback)).longValueExact());
    }
    private AlertOwnership ownership(AlertStateRecord.Head before, Instant now) {
        var previous = before == null ? AlertOwnership.unclaimed() : before.owner();
        if (previous.activeAt(now) && !owner.equals(previous.ownerId())) return null;
        long generation = previous.activeAt(now) ? previous.generation() : Math.incrementExact(previous.generation());
        Instant until = now.plusSeconds(30);
        if (previous.activeAt(now) && previous.leaseUntil().isAfter(until)) until = previous.leaseUntil();
        return new AlertOwnership(generation, owner, until);
    }
    private AlertStateRecord.Head head(Binding b, AlertStateRecord.Head before, AlertUpdate update,
            AlertOwnership ownership, AlertSignal signal, AlarmDiagnostics.SafeTrace trace) {
        return head(b,before,update,ownership,signal,trace,false);
    }
    private AlertStateRecord.Head head(Binding b, AlertStateRecord.Head before, AlertUpdate update,
            AlertOwnership ownership, AlertSignal signal, AlarmDiagnostics.SafeTrace trace,boolean operational) {
        var value = update.snapshot().episode();
        AlertStateRecord.Episode episode = null;
        if (value != null) {
            boolean same = before != null && before.episode() != null && before.episode().value().number() == value.number();
            var original = same ? before.episode().originalBinding() : update.snapshot().rule();
            var diagnostics = same ? before.episode().diagnostics() : AlertStateRecord.Diagnostics.empty(operational
                    || b.definition().typeId().equals("pipeline.failed") || CacheRtt.TYPE.equals(b.definition().typeId()));
            if (operational && diagnostics.status() == AlertStateRecord.DiagnosticStatus.NOT_APPLICABLE) {
                diagnostics = AlertStateRecord.Diagnostics.empty(true);
            }
            if (trace != null && signal != null && diagnostics.status() != AlertStateRecord.DiagnosticStatus.PRUNED) {
                var captured = AlarmDiagnostics.attach(update.snapshot(), signal, trace, diagnostics.history());
                if (captured.isPresent()) diagnostics = AlertStateRecord.Diagnostics.captured(captured.orElseThrow());
            }
            episode = new AlertStateRecord.Episode(original, value, same ? before.episode().policy() : policy,
                    diagnostics, same && before.episode().summariesHandedOff(),same?before.episode().businessFields():null);
        }
        var member = new AlertIntent.Member(update.snapshot().rule(), update.snapshot().episodeSequence(),
                b.definition().header().identity(), b.sourceBindingRevision());
        return new AlertStateRecord.Head(update.snapshot(), deployment, ownership, before == null ? null : before.retiredAt(),
                before != null && before.summariesHandedOff(), episode, member,before == null ? null : before.operationalEvidence(),before == null ? null : before.validationFault());
    }
    private static AlertUpdate timestampValidationFault(AlertUpdate update, Instant originalAt) {
        var opened = update.transitions().stream().filter(transition -> transition.kind() == AlertUpdate.Kind.FIRING)
                .findFirst().orElse(null);
        // Keep future producer timestamps out of the authoritative episode clock.
        if (opened == null || !originalAt.isBefore(opened.at())) return update;
        var snapshot = update.snapshot();
        var value = snapshot.episode();
        var episode = new AlertSnapshot.Episode(value.number(), originalAt, value.severity(), value.endedAt(),
                value.recoveredAt(), value.endReason());
        var stamped = new AlertSnapshot(snapshot.rule(), snapshot.enabled(), snapshot.status(), snapshot.quality(),
                snapshot.lastSequence(), snapshot.lastObservedAt(), snapshot.pendingSince(), snapshot.recoverySince(),
                snapshot.episodeSequence(), episode);
        var transitions = update.transitions().stream().map(transition -> transition == opened
                ? new AlertUpdate.Transition(opened.kind(), originalAt, opened.episode(), opened.severity()) : transition).toList();
        return new AlertUpdate(stamped, transitions, update.ignored());
    }

    private static AlertStateRecord.Episode withBusinessFields(AlertStateRecord.Episode original, ValidationFaultEvidence validation, AlertInput input) {
        if(original==null||original.businessFields()!=null)return original;
        var key=original.originalBinding().key();
        if (input instanceof AlertInput.SrsGap gap)
            return new AlertStateRecord.Episode(original.originalBinding(), original.value(), original.policy(),
                    original.diagnostics(), original.summariesHandedOff(), gap.fields());
        var values=new LinkedHashMap<String,String>();
        if(BuiltinAlarmTypes.VALIDATION_FAILED.equals(key.typeId())&&validation!=null){
            var task=validation.task();
            values.put("pipelineId",task.pipelineId());values.put("taskId",task.taskId());values.put("errorCode",task.errorCode());
            if(validation.firstRunId()!=null)values.put("runId",validation.firstRunId());
        }else if(BuiltinAlarmTypes.ENGINE_UNAVAILABLE.equals(key.typeId())&&original.diagnostics().history()!=null){
            var reason=original.diagnostics().history().first().trace().text();
            if(!Set.of("out-of-memory","node-session-lost","unexpected-stop").contains(reason))return original;
            values.put("nodeId",key.resource().id());values.put("reason",reason);
        }else return original;
        return new AlertStateRecord.Episode(original.originalBinding(),original.value(),original.policy(),original.diagnostics(),
                original.summariesHandedOff(),new AlertIntent.BusinessFields(key.typeId(),values));
    }
    private AlertStore.Outcome commit(Optional<AlertStore.Stored<AlertStateRecord.Head>> retained,
            AlertStateRecord.Head before, AlertStateRecord.Head after, AlertUpdate update, AlertSignal signal, Binding binding) {
        binding.requireCurrent().run();
        var proof=binding.proof().get();if(proof!=null)proof.requireCurrent().run();
        var result = persist(new AlertStore.Commit(AlertStore.CommitKind.STATE_AND_PLAN,
                new AlertStore.StateChange(retained.map(AlertStore.Stored::revision).orElse(0L), before, after,
                        transitions(update, after.episode(), policy), signal,proof,binding.definition().header().revision()), List.of(), List.of()));
        if(proof!=null)proof.requireCurrent().run();binding.requireCurrent().run(); return result;
    }
    private static List<AlertStateRecord.Transition> transitions(AlertUpdate update,
            AlertStateRecord.Episode episode, AlertIntent.Policy fallback) {
        return update.transitions().stream().map(t -> {
            boolean same=episode!=null&&t.episode()==episode.value().number();
            return new AlertStateRecord.Transition(t,
                t.kind() == AlertUpdate.Kind.ADMINISTRATIVELY_ENDED || t.kind() == AlertUpdate.Kind.RESOLVED
                        ? Objects.requireNonNull(episode).value().endReason() : null,
                same ? episode.diagnostics().status() : AlertStateRecord.DiagnosticStatus.NOT_APPLICABLE,
                same ? episode.diagnostics().latest() : null, same ? episode.policy() : fallback);
        }).toList();
    }
}
