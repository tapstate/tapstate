package io.tapstate.spi.store;

import io.tapstate.core.alerting.*;
import java.net.URI;
import java.time.*;
import java.util.*;
import java.util.function.Function;
import java.util.function.Supplier;

/** CONFIG-only alert persistence. No callback exposes a driver session or performs external delivery. */
public interface AlertStore {
    enum Outcome { STAGED, UNCHANGED, CONFLICT }
    enum CommitKind { STATE_AND_PLAN, PLAN, PERMIT, RESULT, END }
    record Stored<T>(long revision,T value) { public Stored { if(revision<1)throw new IllegalArgumentException("positive stored revision required"); Objects.requireNonNull(value); } }
    /** Created by the assembly from original installation/managed-Cluster facts, never deserialized from a request. */
    record Host(AlarmKey.Scope scope, StorageSetupScope setup, AlertChannelPolicy.Deployment deployment, Runnable locallyActive, AlertIntent.SystemRoute managedRoute, AlertIntent.SdkTarget managedTarget,
            java.util.function.Function<AlarmKey.Resource,Optional<ResourceEvidence>> resourceEvidence, Set<AlertChannelPolicy.Capability> availableChannels) {
        public Host(AlarmKey.Scope scope,StorageSetupScope setup,AlertChannelPolicy.Deployment deployment,Runnable active){this(scope,setup,deployment,active,null,null,r->Optional.empty(),Set.of());}
        public Host withChannels(Set<AlertChannelPolicy.Capability> channels){return new Host(scope,setup,deployment,locallyActive,managedRoute,managedTarget,resourceEvidence,channels);}
        public Host { availableChannels=Set.copyOf(availableChannels);if(availableChannels.size()>64)throw new IllegalArgumentException("too many channels");Objects.requireNonNull(resourceEvidence);Objects.requireNonNull(scope);Objects.requireNonNull(setup);Objects.requireNonNull(deployment);Objects.requireNonNull(locallyActive);
            if(!scope.clusterId().equals(setup.clusterId())||deployment==AlertChannelPolicy.Deployment.UNRESOLVED)throw new IllegalArgumentException("unresolved host authority"); }
    }
    sealed interface ResourceEvidence permits NodeEvidence,StorageEvidence { AlarmKey.Resource resource(); }
    /** Captured from the actual membership/lease event; the guard is pure and must refuse expired or foreign producer evidence. */
    record NodeEvidence(AlarmKey.Resource resource,String nodeId,String bootId,long expectedMembershipRevision,
            String producerIncarnation,Runnable requireCurrent,boolean expected,long lifecycleRevision,String supersedingBootId) implements ResourceEvidence {
        public NodeEvidence(AlarmKey.Resource resource,String nodeId,String bootId,long revision,String producer,Runnable guard){this(resource,nodeId,bootId,revision,producer,guard,true,0,null);}
        public NodeEvidence(AlarmKey.Resource resource,String nodeId,String bootId,long revision,String producer,Runnable guard,boolean expected){this(resource,nodeId,bootId,revision,producer,guard,expected,0,null);}
        public NodeEvidence { Objects.requireNonNull(resource);Objects.requireNonNull(nodeId);Objects.requireNonNull(bootId);Objects.requireNonNull(producerIncarnation);Objects.requireNonNull(requireCurrent);
            if(expectedMembershipRevision<1||lifecycleRevision<0||!resource.kind().equals("cluster-node")||!resource.id().equals(nodeId)||!resource.incarnation().equals(bootId))throw new IllegalArgumentException("foreign member evidence"); }
    }
    enum StorageRole { CACHE,MASTER }
    /** Original CONFIG-backed identity only; unavailable CACHE is never queried to infer a replacement resource. */
    record StorageEvidence(AlarmKey.Resource resource,StorageRole role,CacheAuthScope cache,SourceBindingIdentity master) implements ResourceEvidence {
        public StorageEvidence { Objects.requireNonNull(resource);Objects.requireNonNull(role);if(!resource.kind().equals("cluster-storage")||(role==StorageRole.CACHE)!=(cache!=null)||(role==StorageRole.MASTER)!=(master!=null))throw new IllegalArgumentException("foreign storage evidence"); }
    }
    /** Original verified request; revalidate may do IO before a transaction, locallyActive must remain pure. */
    record Access(AlertTestAuthority actor,Runnable revalidate,Runnable locallyActive,Supplier<String> currentVerifierBinding,
            String cloudSubject,String cloudOrganization,String cloudGrantedScope) {
        public Access(AlertTestAuthority actor,Runnable revalidate,Runnable active,Supplier<String> verifier){this(actor,revalidate,active,verifier,null,null,null);}
        public static Access cloud(String subject,String organization,String scope,Runnable revalidate,Runnable active){return new Access(null,revalidate,active,()->"",subject,organization,scope);}
        public String subject(){return actor==null?cloudSubject:actor.subject();}
        public Access { if((actor==null)!=(cloudSubject!=null)||actor==null&&(cloudSubject.isBlank()||cloudOrganization==null||cloudOrganization.isBlank()||cloudGrantedScope==null))throw new IllegalArgumentException("missing verified caller");Objects.requireNonNull(revalidate);Objects.requireNonNull(locallyActive);Objects.requireNonNull(currentVerifierBinding); }
    }
    /** Ephemeral producer proof. The guard is pure; its lease was read before entering CONFIG. */
    record EvaluationProof(PipelineIntentSnapshot pipeline,Runnable requireCurrent,ValidationEvaluation validation) {
        public EvaluationProof(PipelineIntentSnapshot pipeline,Runnable requireCurrent) { this(pipeline,requireCurrent,null); }
        /** Pure local guard retained by an original Pipeline-owned operational producer. */
        public interface PipelineOperationGuard extends Runnable { }
        public static EvaluationProof operation(Runnable pureOriginal){return new EvaluationProof(null,pureOriginal);}
        public EvaluationProof { Objects.requireNonNull(requireCurrent);if(pipeline!=null && pipeline.deleted())throw new IllegalArgumentException("deleted producer intent"); }
    }
    record ValidationEvaluation(AlertInput.Validation input, ValidationReportAdmission.Start completion, Instant completedAt, Long episode) {
        public ValidationEvaluation(AlertInput.Validation input,ValidationReportAdmission.Start completion,Instant completedAt){
            this(input,completion,completedAt,null);
        }
        public ValidationEvaluation {
            Objects.requireNonNull(input);
            if (input.completed() ? completion == null || completedAt == null : completion != null || completedAt != null)
                throw new IllegalArgumentException("invalid validation evaluation proof");
            if(episode!=null&&(!input.completed()||episode<1))throw new IllegalArgumentException("invalid original validation fault round");
        }
    }
    record ValidationRecovery(AlarmKey alarm,long episode) {
        public ValidationRecovery {Objects.requireNonNull(alarm);if(episode<1)throw new IllegalArgumentException("invalid original validation fault round");}
    }
    record ValidationHandoff(boolean frozen,boolean deliveriesPending,ValidationRecovery recovery,boolean complete) { }
    default Optional<ValidationHandoff> validationHandoff(ValidationReportAdmission.Start start,Instant completedAt){return Optional.empty();}
    default boolean freezeValidationHandoff(ValidationReportAdmission.Start start,Instant completedAt,PlanVersion version,
            List<AlertIntent.Record> targets,List<ValidationRecovery> recovery){throw new UnsupportedOperationException();}
    record ValidationHandoffTargets(List<AlertIntent.Record> deliveries, List<ValidationRecovery> recovery) {
        public ValidationHandoffTargets {
            deliveries = List.copyOf(deliveries);
            recovery = List.copyOf(recovery);
        }
    }
    /** Plan from the CONFIG transaction snapshot. The pure callback may be retried, or return empty to defer. */
    default boolean freezeValidationHandoff(ValidationReportAdmission.Start start, Instant completedAt,
            Function<Planning, Optional<ValidationHandoffTargets>> planner) {
        throw new UnsupportedOperationException();
    }
    default void advanceValidationDeliveries(ValidationReportAdmission.Start start,Instant completedAt){throw new UnsupportedOperationException();}
    default void advanceValidationRecovery(ValidationReportAdmission.Start start,Instant completedAt,ValidationRecovery recovery){throw new UnsupportedOperationException();}
    record StateChange(long revision,AlertStateRecord.Head before,AlertStateRecord.Head after,List<AlertStateRecord.Transition> transitions,AlertSignal diagnosticSignal,EvaluationProof proof,Long expectedRuleRevision) {
        public StateChange(long revision,AlertStateRecord.Head before,AlertStateRecord.Head after,List<AlertStateRecord.Transition> transitions,AlertSignal signal,EvaluationProof proof){this(revision,before,after,transitions,signal,proof,null);}
        public StateChange(long revision,AlertStateRecord.Head before,AlertStateRecord.Head after,List<AlertStateRecord.Transition> transitions,AlertSignal diagnosticSignal){this(revision,before,after,transitions,diagnosticSignal,null,null);}
        public StateChange { Objects.requireNonNull(after);transitions=List.copyOf(transitions);if(expectedRuleRevision!=null&&expectedRuleRevision<1)throw new IllegalArgumentException("invalid expected rule revision");if(revision<0||(revision==0)!=(before==null))throw new IllegalArgumentException("invalid state baseline"); }
    }
    record IntentChange(Stored<AlertIntent.Record> before,AlertIntent.Record after) { public IntentChange { Objects.requireNonNull(after); } }
    record ScheduleChange(Stored<AlertSchedule.Record> before,AlertSchedule.Record after) { public ScheduleChange { Objects.requireNonNull(after); } }
    record PlanVersion(long configurationRevision,long alertFence) { }
    record Dependency(AlarmKey root,AlarmKey dependent) { }
    /** Read-only capability evidence; an opaque rule id protects every retained incarnation of that id. */
    record RuleCapability(String ruleId,String typeId,AlarmTypeCatalog.Availability reason,Integer typeVersion,Integer availableVersion,Integer recordVersion) {
        public RuleCapability {Objects.requireNonNull(ruleId);Objects.requireNonNull(reason);}
    }
    default Optional<RuleCapability> unavailableRule(AlertIntent.Frozen frozen,ReadAccess access){return Optional.empty();}
    /** One bounded CONFIG read snapshot. The version must accompany every derived write. */
    record Planning(PlanVersion version,Host host,List<AlertConfiguration.Definition> definitions,
            List<Stored<AlertStateRecord.Head>> states,List<Stored<AlertSchedule.Record>> schedules,
            Map<DeliveryKey,Stored<AlertIntent.Record>> intents,
            Map<FrozenGroupPolicy.Member,AlertStateRecord.Episode> episodes,
            Map<AlertTargetLimit.Domain,AlertTargetLimit> limits,Set<Dependency> dependencies,boolean isolatedRecords,Map<String,RuleCapability> unavailableRules) {
        public Planning(PlanVersion version,Host host,List<AlertConfiguration.Definition> definitions,List<Stored<AlertStateRecord.Head>> states,
                List<Stored<AlertSchedule.Record>> schedules,Map<DeliveryKey,Stored<AlertIntent.Record>> intents,
                Map<FrozenGroupPolicy.Member,AlertStateRecord.Episode> episodes,Map<AlertTargetLimit.Domain,AlertTargetLimit> limits,Set<Dependency> dependencies,boolean isolatedRecords){
            this(version,host,definitions,states,schedules,intents,episodes,limits,dependencies,isolatedRecords,Map.of());
        }
        public Planning(PlanVersion version,Host host,List<AlertConfiguration.Definition> definitions,List<Stored<AlertStateRecord.Head>> states,
                List<Stored<AlertSchedule.Record>> schedules,Map<DeliveryKey,Stored<AlertIntent.Record>> intents,
                Map<FrozenGroupPolicy.Member,AlertStateRecord.Episode> episodes,Map<AlertTargetLimit.Domain,AlertTargetLimit> limits,Set<Dependency> dependencies){
            this(version,host,definitions,states,schedules,intents,episodes,limits,dependencies,false);
        }
        public Planning { definitions=List.copyOf(definitions);states=List.copyOf(states);schedules=List.copyOf(schedules);
            intents=Map.copyOf(intents);episodes=Map.copyOf(episodes);limits=Map.copyOf(limits);dependencies=Set.copyOf(dependencies);unavailableRules=Map.copyOf(unavailableRules); }

        /** Original validation failures that the completed FULL can cover before an episode opens. */
        public List<Stored<AlertStateRecord.Head>> coveredValidationTriggers(ValidationReportAdmission.Start full) {
            var task = full.task();
            return states.stream().filter(row -> {
                var head = row.value();
                var snapshot = head.snapshot();
                var binding = head.binding();
                var proof = head.validationFault();
                if (head.retiredAt() != null || !snapshot.enabled() || binding == null || proof == null
                        || !host.scope().equals(snapshot.rule().key().scope())
                        || (snapshot.status() != AlertSnapshot.Status.PENDING && snapshot.status() != AlertSnapshot.Status.CLEAR)
                        || proof.recoveredBy() >= proof.recoveryFloor() || !proof.canRecover(full.sequence())) return false;
                var original = proof.task();
                return original.pipelineId().equals(task.pipelineId()) && original.taskId().equals(task.taskId())
                        && original.generation().equals(task.generation())
                        && definitions.stream().anyMatch(definition -> definition instanceof AlertConfiguration.Rule rule
                                && rule.header().identity().equals(binding.ruleIdentity())
                                && rule.evaluationRevision() == binding.evaluation().revision()
                                && rule.matches(snapshot.rule().key()));
            }).toList();
        }
    }
    Planning planning();
    /** Empty only when live authoring metadata still matches the caller's complete no-destination proof. */
    default Optional<Planning> planningIfConfigurationChanged(long revision){return Optional.of(planning());}
    /** Empty only when live authoring revision and alert write fence still match the caller's idle proof. */
    default Optional<Planning> planningIfVersionChanged(PlanVersion version){return Optional.of(planning());}
    /** Conservative fallback for stores without a scoped all-purpose existence probe. */
    default boolean deliveryIntentsEmpty(){return false;}
    default Optional<AlertMaintenance> maintenance() { return Optional.empty(); }
    record Commit(CommitKind kind,StateChange state,List<IntentChange> intents,List<ScheduleChange> schedules,PlanVersion version) {
        public Commit(CommitKind kind,StateChange state,List<IntentChange> intents,List<ScheduleChange> schedules){this(kind,state,intents,schedules,null);}
        public Commit { Objects.requireNonNull(kind);intents=List.copyOf(intents);schedules=List.copyOf(schedules);
            if(intents.size()>100||schedules.size()>100||state==null&&intents.isEmpty()&&schedules.isEmpty())throw new IllegalArgumentException("empty or oversized alert commit"); }
    }
    record PreparedCandidate(AlertTestCommand.Parameters parameters,AlertIntent.CandidateTarget target,AlertIntent.EncryptedCandidate encrypted) {
        @Override public String toString(){return "PreparedAlertCandidate[redacted]";}
    }
    /** Safe query capabilities and typed keyset cursors. Guards remain process-local inside CONFIG; request IO revalidation belongs outside. */
    record ReadAccess(boolean allResources,Set<AlarmKey.Resource> resources,Runnable requireActive) {
        public ReadAccess { resources=Set.copyOf(resources);Objects.requireNonNull(requireActive);if(resources.size()>1000||allResources&&!resources.isEmpty())throw new IllegalArgumentException("invalid authorized resources"); }
        public boolean permits(AlarmKey key){return allResources||resources.contains(key.resource());}
    }
    record ActiveCursor(int severityRank,long secondOrder,int nanoOrder,AlarmKey key) { }
    record AlarmFilter(AlarmSeverity severity,String search,AlertConfiguration.Match match) {
        public AlarmFilter { if(search!=null&&(search.length()>128||search.codePoints().anyMatch(Character::isISOControl)))throw new io.tapstate.core.common.TapstateException(AlertError.INVALID_CONFIGURATION,Map.of("field","search","reason","outside-query-budget"),null); }
    }
    record ActivePage(long total,List<Stored<AlertStateRecord.Head>> rows,ActiveCursor next,boolean isolatedRecords) {public ActivePage{rows=List.copyOf(rows);}}
    record HistoryPage(List<AlertStateRecord.Episode> rows,Long nextEpisode,boolean isolatedRecords){public HistoryPage{rows=List.copyOf(rows);}}
    record TransitionCursor(long revision,int ordinal){ }
    record TransitionPage(List<AlertStateRecord.Transition> rows,TransitionCursor next,boolean isolatedRecords){public TransitionPage{rows=List.copyOf(rows);}}
    record DueCursor(Instant candidateAt,String purpose,String deliveryId){ }
    record DuePage(List<Stored<AlertIntent.Record>> rows,DueCursor next,boolean isolatedRecords){public DuePage{rows=List.copyOf(rows);}}
    record ScheduleCursor(Instant candidateAt,AlertSchedule.Key key){ }
    record SchedulePage(List<Stored<AlertSchedule.Record>> rows,ScheduleCursor next,boolean isolatedRecords){public SchedulePage{rows=List.copyOf(rows);}}
    record DefinitionPage(List<AlertConfiguration.Definition> rows,String nextId,Map<String,RuleCapability> unavailableRules){
        public DefinitionPage(List<AlertConfiguration.Definition> rows,String nextId){this(rows,nextId,Map.of());}
        public DefinitionPage{rows=List.copyOf(rows);unavailableRules=Map.copyOf(unavailableRules);}}
    record ResourcePage(List<AlarmKey.Resource> rows,String nextId){public ResourcePage{rows=List.copyOf(rows);}}
    default ResourcePage resources(String kind,String after,int limit,Access access){throw new UnsupportedOperationException();}
    record EpisodeCursor(AlarmKey key,long number,long secondOrder,int nanoOrder) { }
    record EndedPage(List<AlertStateRecord.Episode> rows,EpisodeCursor next,boolean isolatedRecords){public EndedPage{rows=List.copyOf(rows);}}
    record DeliveryPage(List<Stored<AlertIntent.Record>> rows,String nextId,boolean isolatedRecords){public DeliveryPage{rows=List.copyOf(rows);}}
    record EvaluationPage(List<Stored<AlertStateRecord.Head>> rows,AlarmKey next,Set<AlarmKey.Resource> removedResources,Set<AlarmKey> obsoleteBindings){
        public EvaluationPage(List<Stored<AlertStateRecord.Head>> rows,AlarmKey next){this(rows,next,Set.of(),Set.of());}
        public EvaluationPage(List<Stored<AlertStateRecord.Head>> rows,AlarmKey next,Set<AlarmKey.Resource> removedResources){this(rows,next,removedResources,Set.of());}
        public EvaluationPage{rows=List.copyOf(rows);removedResources=Set.copyOf(removedResources);obsoleteBindings=Set.copyOf(obsoleteBindings);}
    }

    Optional<Stored<AlertStateRecord.Head>> state(AlarmKey key,ReadAccess access);
    /** Returns parameters only when the current definition is exactly the original evaluation revision. */
    default Optional<AlertConfiguration.Rule> originalRule(AlertRule binding,ReadAccess access){return Optional.empty();}
    Optional<Stored<AlertIntent.Record>> test(AlertTestCommand.Key key,Access access);
    Optional<Stored<AlertIntent.Record>> intent(AlertIntent.Identity identity,Access access);
    Optional<AlertConfiguration.Definition> definition(AlertConfiguration.Kind kind,String id,Access access);
    DefinitionPage definitions(AlertConfiguration.Kind kind,String after,int limit,Access access);
    /** Fixed-size index windows; filtered empty pages may still carry a continuation. */
    default EndedPage ended(EpisodeCursor after,int limit,ReadAccess access,AlertSnapshot.EndReason reason){throw new UnsupportedOperationException();}
    default DeliveryPage deliveries(String after,int limit,String channel,DeliveryEvidence.Outcome outcome,ReadAccess access){throw new UnsupportedOperationException();}
    default Optional<Stored<AlertIntent.Record>> delivery(String id,ReadAccess access){throw new UnsupportedOperationException();}
    /** Background evaluation only, scoped by the original Host; unknown records fail the whole page. */
    DefinitionPage evaluationRules(String after,int limit);
    EvaluationPage evaluationStates(AlarmKey after,int limit);
    /** All current rules and one retained-state page. Cluster-node rows require evaluationStates after observer refresh. */
    record EvaluationSnapshot(DefinitionPage rules,EvaluationPage states) { }
    EvaluationSnapshot evaluationSnapshot(AlarmKey after,int limit);
    Outcome saveDefinition(AlertConfiguration.Definition before,AlertConfiguration.Definition after,Access access);
    Outcome saveReceiver(AlertReceiver before,AlertReceiver after,PrivateMaterial replacement,boolean retainOriginalMaterial,Access access);
    enum PrivateField { AUTHENTICATION,PRIVATE_CA,ENDPOINT }
    default PreparedCandidate prepareCandidate(AlertTestCommand.Key key,AlertTestCommand.Parameters form,AlertReceiver.Transport transport,
            AlertConfiguration.Identity existingReceiver,long bindingRevision,PrivateMaterial material,Access access){
        return prepareCandidate(key,form,transport,existingReceiver,bindingRevision,material,Set.of(),access);
    }
    PreparedCandidate prepareCandidate(AlertTestCommand.Key key,AlertTestCommand.Parameters form,AlertReceiver.Transport transport,
            AlertConfiguration.Identity existingReceiver,long bindingRevision,PrivateMaterial material,Set<PrivateField> retainOriginal,Access access);
    Stored<AlertIntent.Record> admitTest(AlertIntent.Record candidate,Access access);
    Outcome commit(Commit candidate);
    Outcome commitAsCaller(Commit candidate,Access access);
    PrivateMaterial resolvePermittedMaterial(AlertIntent.Identity identity,DeliveryAttempt.Permit permit,Access access);
    ActivePage active(ActiveCursor after,int limit,ReadAccess access);
    default ActivePage activeFiltered(ActiveCursor after,int limit,ReadAccess access,AlarmFilter filter){throw new UnsupportedOperationException();}
    HistoryPage history(AlarmKey key,Long after,int limit,ReadAccess access);
    TransitionPage transitions(AlarmKey key,TransitionCursor after,int limit,ReadAccess access);
    DuePage dueIntents(Instant through,DueCursor after,int limit);
    SchedulePage dueSchedules(Instant through,ScheduleCursor after,int limit);

    /** Caller-owned private data, erased on close and never returned by public configuration queries. */
    final class PrivateMaterial implements AutoCloseable {
        private byte[] authentication,privateCa;private URI endpoint;private boolean closed;
        public PrivateMaterial(byte[] authentication,byte[] privateCa,URI endpoint){this.authentication=authentication==null?null:authentication.clone();this.privateCa=privateCa==null?null:privateCa.clone();this.endpoint=endpoint;}
        public byte[] authentication(){requireOpen();return authentication==null?null:authentication.clone();}
        public byte[] privateCa(){requireOpen();return privateCa==null?null:privateCa.clone();}
        public URI endpoint(){requireOpen();return endpoint;}
        private void requireOpen(){if(closed)throw new IllegalStateException("private material is closed");}
        @Override public void close(){if(authentication!=null)Arrays.fill(authentication,(byte)0);if(privateCa!=null)Arrays.fill(privateCa,(byte)0);authentication=null;privateCa=null;endpoint=null;closed=true;}
        @Override public String toString(){return "AlertPrivateMaterial[redacted]";}
    }
}
