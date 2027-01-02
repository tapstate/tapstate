package io.tapstate.adapters.mongostore;

import com.mongodb.client.*;
import io.tapstate.core.alerting.*;
import io.tapstate.core.alerting.AlertConfiguration.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.alerting.ReceiverSecretMaterial;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import java.util.function.Function;
import java.util.function.BiFunction;
import java.util.concurrent.atomic.AtomicReference;
import org.bson.Document;

/** Composes the three alert fragments in the original CONFIG transaction and rechecks current authority. */
final class MongoAlertCoordinator implements AlertStore {
    private static final int MAX_DEFINITIONS = 1000;
    private static final String CLUSTER_NODE_KIND = "cluster-node";
    private static final String REVISION_FIELD = "revision";
    private final MongoConfigurationDomain domain;private final MongoDatabase db;private final SourceConfigCipherProvider keys;
    private final MongoConfigurationArtifactStore artifacts;private final MongoConfigurationSecurityStores security;
    private final MongoStorageBindingStore bindings;private final Host host;private final Clock clock;private final AlarmTypeCatalog catalog;
    private final MongoAlertConfigurationStore definitions;private final MongoAlertStateStore states;private final MongoAlertNotificationStore notifications;
    private final MongoAlertNodeLifecycleStore nodes;
    private final MongoAlertMaintenance maintenance;
    private final AtomicReference<AlertMaintenancePolicy.Capacity> capacity=new AtomicReference<>(AlertMaintenancePolicy.Capacity.initial());
    private volatile Instant capacityMeasuredAt;
    private volatile boolean capacityProtection;
    private final Map<String,Integer> admissionRates=new HashMap<>();
    private Instant admissionMinute;
    private long admissionTotal,lastSampleAdmissionTotal,carriedAdmissionBytes,measuredCapacityBytes;
    private synchronized long pendingAdmissionBytes(){return carriedAdmissionBytes+admissionTotal-lastSampleAdmissionTotal;}
    private static long admissionBytes(String resource){return switch(resource){
        case "alert_instances" -> 64L*1024;
        case "alert_transitions" -> 16L*1024;
        case "alert_notification_schedules" -> (long)AlertSchedule.MAX_BYTES+AlertIntent.MAX_BYTES;
        case "alert_delivery_intents" -> AlertIntent.MAX_BYTES;
        case "alert_receivers" -> 64L*1024;
        default -> 256L*1024;
    };}

    private synchronized void admission(String resource,int count) {
        if(count<1)return;Instant minute=clock.instant().truncatedTo(java.time.temporal.ChronoUnit.MINUTES);
        if(!minute.equals(admissionMinute)){admissionMinute=minute;admissionRates.clear();}
        int current=admissionRates.getOrDefault(resource,0);
        if(count>1000-current)throw new TapstateException(AlertError.INVALID_CONFIGURATION,Map.of("field",resource,"reason","admission-rate"),null);
        admissionRates.put(resource,current+count);
        long growth=Math.multiplyExact(admissionBytes(resource),count);
        if(capacityProtection){requireCapacity(false,true);
            if(growth>AlertMaintenancePolicy.CAPACITY_BYTES-measuredCapacityBytes-pendingAdmissionBytes())
                throw new TapstateException(AlertError.INVALID_CONFIGURATION,Map.of("field","alertCapacity","reason","storage-pressure"),null);}
        admissionTotal=Math.addExact(admissionTotal,growth);maintenance.writeAttempt(resource,count);
    }

    private synchronized void observedCapacity(AlertMaintenance.Inventory inventory) {
        if(capacityMeasuredAt==null || !inventory.measuredAt().isBefore(capacityMeasuredAt.plusSeconds(60))) {
            carriedAdmissionBytes=admissionTotal-lastSampleAdmissionTotal;lastSampleAdmissionTotal=admissionTotal;
            measuredCapacityBytes=inventory.logicalBytes();capacity.set(capacity.get().sample(inventory.logicalBytes()));capacityMeasuredAt=inventory.measuredAt();
        }
    }
    private void requireCapacity(boolean lowPriority,boolean newFact) {
        if((lowPriority||newFact) && capacityProtection && (capacityMeasuredAt==null || capacityMeasuredAt.isAfter(clock.instant()) || java.time.Duration.between(capacityMeasuredAt,clock.instant()).compareTo(Duration.ofSeconds(120))>0))
            throw new TapstateException(AlertError.INVALID_CONFIGURATION,Map.of("field","alertCapacity","reason","capacity-unavailable"),null);
        long estimate=measuredCapacityBytes+pendingAdmissionBytes();
        if(lowPriority&&(!capacity.get().admitsTestOrReminder() || capacityProtection && estimate>=AlertMaintenancePolicy.CAPACITY_BYTES*9/10)
                || newFact&&(!capacity.get().admitsNewFact() || capacityProtection && estimate>=AlertMaintenancePolicy.CAPACITY_BYTES))
            throw new TapstateException(AlertError.INVALID_CONFIGURATION,Map.of("field","alertCapacity","reason","storage-pressure"),null);
    }
    @Override public Optional<AlertMaintenance> maintenance(){return Optional.of(maintenance);}

    MongoAlertCoordinator(MongoConfigurationDomain domain,MongoDatabase db,SourceConfigCipherProvider keys,MongoConfigurationArtifactStore artifacts,
            MongoConfigurationSecurityStores security,MongoStorageBindingStore bindings,Host host,AlarmTypeCatalog catalog,Clock clock) {
        this.domain=domain;this.db=db;this.keys=keys;this.artifacts=artifacts;this.security=security;this.bindings=bindings;this.host=host;this.clock=clock;this.catalog=catalog;
        this.definitions=domain.alertDefinitions(host.scope(),catalog);this.states=new MongoAlertStateStore(db,host.scope(),host.locallyActive());
        if(host.deployment()==AlertChannelPolicy.Deployment.ON_PREM&&!host.scope().authorityId().equals(host.setup().installationId()))throw stale("installation-authority");
        this.notifications=new MongoAlertNotificationStore(db,host.scope(),host.deployment(),host.locallyActive(),clock);
        this.nodes=new MongoAlertNodeLifecycleStore(domain,db,keys,bindings,host.scope(),host.setup(),host.locallyActive());
        this.maintenance=new MongoAlertMaintenance(c->c.on(db),host.scope(),clock,new MongoAlertMaintenance.Transactions(){
            public void verify(Duration remaining){host.locallyActive().run();try{if(domain.alertAuthorityVersion(new MongoReadBudget(remaining).withoutCallbackRetries())!=MongoAlertStorageSchema.VERSION)throw unreadable("schema-capability");}
                catch(MongoReadBudget.MaintenanceConflict conflict){throw new TapstateException(IoError.STORE_UNAVAILABLE,Map.of("detail","maintenance-contention"),null);}}
            public <T>T run(boolean write,Duration remaining,Function<ClientSession,T> action){try{return maintenanceTx(write,remaining,action);}
                catch(MongoReadBudget.MaintenanceConflict conflict){if(write)throw conflict;throw new TapstateException(IoError.STORE_UNAVAILABLE,Map.of("detail","maintenance-contention"),null);}}
        },this::maintenanceMutation,this::observedCapacity,this::pendingAdmissionBytes,()->capacityProtection=true,(session,row)->{
            if(!nodes.currentRegistration(session,row.registration()))return false;
            var proof=host.resourceEvidence().apply(row.registration().key().resource());
            if(proof.isEmpty() || !(proof.orElseThrow() instanceof NodeEvidence n))return true;
            n.requireCurrent().run();
            if(n.lifecycleRevision()!=row.revision() || !n.producerIncarnation().equals(row.registration().producerIncarnation()))throw stale("cleanup-node-proof");
            if(n.expected())return true;
            if(row.phase()==AlertNodeLifecycleStore.Phase.EXPECTED && nodes.successor(session,row).isEmpty())return true;
            return false;
        });
    }
    /** New versions may add the missing default to a bound CONFIG with the current alert capability. */
    void ensureBuiltinRule(String typeId) {
        var candidate = MongoAlertConfigurationStore.initialRules(host.scope(), host.deployment(), clock.instant()).stream()
                .filter(rule -> typeId.equals(rule.typeId())).findFirst().orElseThrow();
        String id = candidate.header().identity().id();
        domain.alertTransaction(new MongoReadBudget(Duration.ofSeconds(10)), session -> {
            host.locallyActive().run();
            if (definitions.load(session, Kind.RULE, id).isPresent()
                    || !hasDefinitionCapacity(session, SystemCollections.ALERT_RULES)) return null;
            var reading = currentHost(session, true);
            domain.requireVerifiedAlertSchema(reading.marker());
            if (reading.cache() == null) throw stale("cache-binding");
            keyFence(session, reading);
            ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(db), db);
            if (definitions.stage(session, null, candidate) != MongoAlertConfigurationStore.Stage.STAGED) {
                throw new IllegalStateException("default rule creation changed within the transaction snapshot");
            }
            host.locallyActive().run();
            return null;
        });
    }

    private <T>T tx(Access access,boolean write,boolean authoring,Function<ClientSession,T> action) {
        return tx(access,write,authoring,null,action);
    }
    private <T>T tx(Access access,boolean write,boolean authoring,PlanVersion planned,Function<ClientSession,T> action) {
        return txWithHost(access,write,authoring,planned,false,null,(session,hostReading)->action.apply(session));
    }
    private <T>T txWithHost(Access access,boolean write,boolean authoring,PlanVersion planned,boolean runtimeWrite,MongoAlertWriteFacts.Request request,BiFunction<ClientSession,HostReading,T> action) {
        if(access!=null){access.revalidate().run();access.locallyActive().run();}
        host.locallyActive().run(); var verifiedSchema=domain.currentAlertSchema();
        return StoreIo.call(()->domain.alertTransaction(new MongoReadBudget(Duration.ofSeconds(10)),session->{
            // Reject obsolete background proposals before touching shared write fences.
            // Callback retries obtain a new preimage; accepted writes keep the original CAS.
            Document preimage = planned == null ? null : ConfigurationVersion.alertWritePreimage(
                    session, SystemCollections.CONFIGURATION_VERSION.on(db));
            if (preimage != null && (!Long.valueOf(planned.configurationRevision()).equals(preimage.get("revision"))
                    || !Long.valueOf(planned.alertFence()).equals(preimage.get(ConfigurationVersion.ALERT_FENCE)))) throw new Conflict();
            var hostReading=currentHost(session,write,false,preimage,runtimeWrite,request);
            domain.requireVerifiedAlertSchema(hostReading.marker());if(access!=null){currentActor(session,access.actor(),access);if(write&&access.actor()==null&&!Set.of("WRITE","ADMIN").contains(access.cloudGrantedScope()))throw stale("cloud-write-permission");}
            if(write){
                keyFence(session,hostReading);
                if(authoring)ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(db), db);
                else if (preimage == null) ConfigurationVersion.advanceAlert(session,SystemCollections.CONFIGURATION_VERSION.on(db),hostReading.version());
                else ConfigurationVersion.advanceAlert(session,SystemCollections.CONFIGURATION_VERSION.on(db),preimage);
            }
            T result=action.apply(session,hostReading);domain.requireVerifiedAlertSchema(verifiedSchema);
            host.locallyActive().run();if(access!=null)access.locallyActive().run();return result;
        }));
    }
    private void keyFence(ClientSession session,HostReading reading) {
        String key=keys.currentForWrite().activeKeyId();
        boolean fenced=reading.facts()==null?keys.fenceWrite(new SourceConfigWriteScope(session),key)
                :domain.fenceAlertKey(session,key,reading.facts().row(SystemCollections.CLUSTER_KEYS,"cluster"));
        if(!fenced)throw stale("configuration-key");
    }
    private <T>T maintenanceTx(boolean write,Duration remaining,Function<ClientSession,T> action) {
        host.locallyActive().run();return StoreIo.call(()->domain.alertMaintenanceTransaction(new MongoReadBudget(remaining),session->{
            currentHost(session,write);
            if(write){if(!keys.fenceWrite(new SourceConfigWriteScope(session),keys.currentForWrite().activeKeyId()))throw stale("configuration-key");
                ConfigurationVersion.advanceAlert(session,SystemCollections.CONFIGURATION_VERSION.on(db));}
            T result=action.apply(session);host.locallyActive().run();return result;
        }));
    }
    private record HostReading(Document marker, Document version, Boolean deliveryIntentsEmpty, CachePreparation cache, MongoAlertWriteFacts facts) {}

    private HostReading currentHost(ClientSession session,boolean write) {
        return currentHost(session, write, false);
    }
    private HostReading currentHost(ClientSession session, boolean write, boolean includeDelivery) {
        return currentHost(session, write, includeDelivery, null);
    }
    private HostReading currentHost(ClientSession session, boolean write, boolean includeDelivery, Document preimage) {
        return currentHost(session,write,includeDelivery,preimage,false,null);
    }
    private HostReading currentHost(ClientSession session, boolean write, boolean includeDelivery, Document preimage,boolean runtimeWrite,MongoAlertWriteFacts.Request request) {
        if(!write){
            host.locallyActive().run();var facts=bindings.admittedAlertHost(session, includeDelivery);
            if(facts!=null)return admittedHost(facts);
        }
        host.locallyActive().run();
        if(runtimeWrite&&write&&bindings.supportsAlertWriteFacts()) {
            var captured=MongoAlertWriteFacts.read(db,session,request);
            if(captured!=null&&captured.singletonRecovery()) {
                var stored=captured.row(SystemCollections.STORAGE_BINDING,"cluster");
                if(stored!=null&&stored.get("defaultSourceId") instanceof String sourceId&&stored.get("bindingVersion") instanceof Long boundVersion&&boundVersion>0) {
                    var setup=captured.row(SystemCollections.STORAGE_SETUP,"cluster");

                    boolean collision=false;
                    for(var table:MongoAlertWriteFacts.ARTIFACTS) if(table!=SystemCollections.SOURCES&&captured.row(table,sourceId)!=null){collision=true;break;}
                    var audited=bindings.auditedObservationFacts(captured.identity(),setup,stored,captured.row(SystemCollections.STORAGE_RECOVERY,"cluster"),
                            captured.row(SystemCollections.SOURCES,sourceId),captured.row(SystemCollections.PDK_NOTE_SCOPES,new Document("bindingVersion",boundVersion).append("namespace","pdk.global-state")),collision);
                    var cache=audited.preparation();var binding=audited.binding();
                    if(!MongoAlertHostIdentity.current(setup,host.setup(),binding))throw stale("host-installation");
                    if((binding.mode()==StorageBinding.Mode.OP)!=(host.deployment()==AlertChannelPolicy.Deployment.ON_PREM))throw stale("deployment");
                    var version=preimage==null?captured.row(SystemCollections.CONFIGURATION_VERSION,ConfigurationVersion.ID):preimage;
                    return new HostReading(hostMarker(captured.row(SystemCollections.SCHEMA_MIGRATIONS,"config"),version,keys.currentForWrite().activeKeyId()),version,null,cache,captured);
                }
            }
        }
        var scope=host.setup();
        var facts=bindings.readForTransaction(session);
        Document setup=facts.setup();
        var binding=facts.loaded().map(MongoStorageBindingStore.Loaded::binding);
        if(!MongoAlertHostIdentity.current(setup,scope,binding.orElse(null)))throw stale("host-installation");
        if(binding.isPresent()&&(binding.get().mode()==StorageBinding.Mode.OP)!=(host.deployment()==AlertChannelPolicy.Deployment.ON_PREM))throw stale("deployment");
        Document schema=SystemCollections.SCHEMA_MIGRATIONS.on(db).find(session,new Document("_id","config")).first();
        Document version=preimage==null?SystemCollections.CONFIGURATION_VERSION.on(db).find(session,new Document("_id",ConfigurationVersion.ID)).first():preimage;
        return new HostReading(hostMarker(schema,version,write?keys.currentForWrite().activeKeyId():domain.alertReadKeyId(session)), version, null, facts.loaded().map(MongoStorageBindingStore.Loaded::cachePreparation).orElse(null), null);
    }
    private HostReading admittedHost(MongoStorageBindingStore.AlertHostFacts facts) {
        if(!MongoAlertHostIdentity.current(facts.setup(),host.setup(),facts.binding()))throw stale("host-installation");
        if((facts.binding().mode()==StorageBinding.Mode.OP)!=(host.deployment()==AlertChannelPolicy.Deployment.ON_PREM))throw stale("deployment");
        return new HostReading(hostMarker(facts.schema(),facts.version(),domain.alertReadKeyId(facts.key())), facts.version(), facts.deliveryIntentsEmpty(), null, null);
    }
    private Document hostMarker(Document schema,Document version,String keyId){
        if(schema==null)throw unreadable("schema-capability");
        var marker=MongoAlertStorageSchema.verifyAuthorityState(schema,version,host.setup().clusterId(),keyId);
        if(marker==null||!Integer.valueOf(MongoAlertStorageSchema.VERSION).equals(marker.get("installedVersion")))throw unreadable("schema-capability");
        return marker;
    }
    private void currentActor(ClientSession session,AlertTestAuthority actor,Access access) {
        if(access.actor()==null){
            if(host.deployment()!=AlertChannelPolicy.Deployment.CLOUD_MANAGED||!host.scope().authorityId().equals(access.cloudOrganization())
                    ||!Set.of("READ","WRITE","ADMIN").contains(access.cloudGrantedScope()))throw stale("cloud-caller");return;
        }
        if(host.deployment()!=AlertChannelPolicy.Deployment.ON_PREM||!actor.realm().equals(host.setup().installationId())||!actor.grantedScope().equals("ADMIN"))throw stale("actor-permission");
        if(actor.mechanism()==AlertTestAuthority.Mechanism.MACHINE_TOKEN) {
            var token=security.tokenInTransaction(session,actor.subject()).orElseThrow(()->stale("actor-token"));
            if(token.revoked()||!token.scope().equals(actor.grantedScope())||!token.authenticationBinding().equals(actor.credentialBinding()))throw stale("actor-token");
        } else {
            if(!clock.instant().isBefore(actor.expiresAt())||!actor.credentialBinding().equals(access.currentVerifierBinding().get()))throw stale("actor-jwt");
            Document user=SystemCollections.CONFIG_USERS.on(db).find(session,new Document("_id",actor.subject())).first();
            if(user==null||!MongoFirstAdminStore.decodeUser(user).role().equalsIgnoreCase("admin"))throw stale("actor-user-permission");
        }
    }
    @Override public Optional<Stored<AlertStateRecord.Head>> state(AlarmKey key,ReadAccess access) {
        visible(key,access);var result=tx(null,false,false,s->states.loadEnvelope(s,key).map(v->new Stored<>(v.revision(),v.value())));access.requireActive().run();return result;
    }
    @Override public Optional<Stored<AlertIntent.Record>> test(AlertTestCommand.Key key,Access access){
        Objects.requireNonNull(access);scope(key.scope());if(access.actor()==null||!key.actorPrincipal().equals(access.actor().principalKey()))throw stale("test-query-actor");
        return tx(access,false,false,s->notifications.testIntent(s,key).map(v->new Stored<>(v.recordRevision(),v.value())));
    }
    @Override public Optional<Stored<AlertIntent.Record>> intent(AlertIntent.Identity key,Access access) {
        scope(key.scope());return tx(access,false,false,s->notifications.intent(s,key).map(v->new Stored<>(v.recordRevision(),v.value())));
    }
    @Override public Optional<Rule> originalRule(AlertRule binding,ReadAccess access){
        visible(binding.key(),access);
        var result=tx(null,false,false,s->{var head=states.loadEnvelope(s,binding.key());
            if(head.isEmpty()||head.get().value().binding()==null)return Optional.<Rule>empty();
            var identity=head.get().value().binding().ruleIdentity();
            if(!AlertOperationDomain.belongs(identity.incarnation(),binding.key()))return Optional.<Rule>empty();
            return definitions.load(s,Kind.RULE,identity.id()).map(MongoAlertConfigurationCodec.Stored::definition)
                    .filter(Rule.class::isInstance).map(Rule.class::cast)
                    .filter(rule->rule.header().identity().equals(identity)&&rule.evaluationRevision()==binding.revision());
        });access.requireActive().run();return result;
    }
    @Override public Optional<RuleCapability> unavailableRule(AlertIntent.Frozen frozen,ReadAccess access){
        access.requireActive().run();scope(frozen.identity().scope());for(var member:frozen.members())visible(member.evaluation().key(),access);
        var result=tx(null,false,false,session->unavailableRule(session,frozen.members()));access.requireActive().run();return result;
    }
    private Optional<RuleCapability> unavailableRule(ClientSession session,List<AlertIntent.Member> members){
        for(var member:members){
            var unavailable=unavailableRule(session,member);
            if(unavailable.isPresent())return unavailable;
        }
        return Optional.empty();
    }
    private Optional<RuleCapability> unavailableRule(ClientSession session,AlertIntent.Member member){
        var identity=member.ruleIdentity();scope(identity.scope());
        String typeId=member.evaluation().key().typeId();
        if(BuiltinAlarmTypes.retired(typeId))return Optional.empty();
        if(catalog.types().stream().noneMatch(type->type.id().equals(typeId)))
            return Optional.of(new RuleCapability(identity.id(),typeId,AlarmTypeCatalog.Availability.UNKNOWN_TYPE,null,null,null));
        var header=SystemCollections.ALERT_RULES.on(db).find(session,new Document("_id",MongoAlertConfigurationCodec.key(host.scope(),identity.id())))
                .projection(new Document("_id",1).append("kind",1).append("formatVersion",1)).first();
        var future=MongoAlertConfigurationCodec.futureRuleFormat(host.scope(),identity.id(),header);
        if(future.isPresent())return Optional.of(new RuleCapability(identity.id(),typeId,AlarmTypeCatalog.Availability.UNSUPPORTED_RECORD_VERSION,null,null,future.orElseThrow()));
        var current=definitions.load(session,Kind.RULE,identity.id()).map(MongoAlertConfigurationCodec.Stored::definition).filter(Rule.class::isInstance).map(Rule.class::cast);
        if(current.isPresent()&&current.orElseThrow().header().identity().equals(identity)&&current.orElseThrow().evaluationRevision()==member.evaluation().revision()
                &&current.orElseThrow().typeId().equals(typeId))return ruleCapability(current.orElseThrow());
        return Optional.empty();
    }
    private Optional<RuleCapability> ruleCapability(Rule rule){
        if (BuiltinAlarmTypes.retired(rule.typeId())) return Optional.empty();
        var descriptor=catalog.types().stream().filter(type->type.id().equals(rule.typeId())).findFirst();
        if(descriptor.isEmpty())return Optional.of(new RuleCapability(rule.header().identity().id(),rule.typeId(),AlarmTypeCatalog.Availability.UNKNOWN_TYPE,rule.typeVersion(),null,null));
        if(descriptor.orElseThrow().version()!=rule.typeVersion())return Optional.of(new RuleCapability(rule.header().identity().id(),rule.typeId(),AlarmTypeCatalog.Availability.UNSUPPORTED_TYPE_VERSION,rule.typeVersion(),descriptor.orElseThrow().version(),null));
        return Optional.empty();
    }
    @Override public Optional<Definition> definition(Kind kind,String id,Access access) {
        return tx(access,false,false,s->definitions.load(s,kind,id).map(MongoAlertConfigurationCodec.Stored::definition));
    }
    @Override public DefinitionPage definitions(Kind kind,String after,int limit,Access access){return tx(access,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).definitions(s,kind,after,limit));}
    @Override public ResourcePage resources(String kind,String after,int limit,Access access){
        if(limit<1||limit>100)throw stale("resource-page-limit");
        if(!Set.of("source","pipeline").contains(kind))return new ResourcePage(List.of(),null);
        return tx(access,false,false,s->{
            var collection=kind.equals("source")?SystemCollections.SOURCES:SystemCollections.PIPELINES;
            var filter=after==null?new Document():new Document("_id",new Document("$gt",after));
            var raw=collection.on(db).find(s,filter).hintString("_id_").sort(new Document("_id",1)).limit(limit+1).into(new ArrayList<>());
            boolean more=raw.size()>limit;if(more)raw.removeLast();var rows=new ArrayList<AlarmKey.Resource>();
            for(var row:raw){String id=row.getString("_id");if(kind.equals("source"))rows.add(new AlarmKey.Resource(kind,id,MongoSourceIdentity.read(row).binding().incarnation()));
                else{var state=MongoPipelineStateMappings.decode(id,SystemCollections.OPERATOR_GENERATIONS.on(db).find(s,new Document("_id",id)).first());
                    if(state.phase()==PipelineStateMapping.Phase.ACTIVE)rows.add(new AlarmKey.Resource(kind,id,Long.toString(state.stateGeneration())));}}
            return new ResourcePage(rows,more?raw.getLast().getString("_id"):null);
        });
    }
    @Override public DefinitionPage evaluationRules(String after,int limit){return tx(null,false,false,s->evaluationRules(s,after,limit));}
    private DefinitionPage evaluationRules(ClientSession s,String after,int limit){
        var page=new MongoAlertReads(db,host.scope(),states,clock).definitions(s,Kind.RULE,after,limit);var unavailable=new HashMap<>(page.unavailableRules());var available=new ArrayList<Definition>();
        for(var value:page.rows()){
            var rule = (Rule) value;
            if (!BuiltinAlarmTypes.retired(rule.typeId())){
                var issue=ruleCapability(rule);if(issue.isPresent())unavailable.put(value.header().identity().id(),issue.orElseThrow());else available.add(value);
            }
        }
        return new DefinitionPage(available,page.nextId(),unavailable);
    }
    @Override public EvaluationPage evaluationStates(AlarmKey after,int limit){return tx(null,false,false,s->evaluationStates(s,after,limit,true));}
    private EvaluationPage evaluationStates(ClientSession s,AlarmKey after,int limit,boolean nodeEvidenceReady){
        var page=new MongoAlertReads(db,host.scope(),states,clock).evaluationStates(s,after,limit);var removed=new HashSet<AlarmKey.Resource>();var superseded=new HashSet<AlarmKey>();
        var resources = page.rows().stream().map(row -> row.value().snapshot().rule().key().resource()).toList();
        var pages = new EnumMap<SystemCollections, Map<String, Document>>(SystemCollections.class);
        for(var row:page.rows()){
            var key=row.value().snapshot().rule().key();
            var resource=key.resource();
            if (BuiltinAlarmTypes.retired(key.typeId()) || !nodeEvidenceReady && resource.kind().equals(CLUSTER_NODE_KIND)) continue;
            SystemCollections table = switch (resource.kind()) {
                case "pipeline" -> SystemCollections.OPERATOR_GENERATIONS;
                case "source" -> SystemCollections.SOURCES;
                default -> null;
            };
            Document captured = table == null ? null : pages.computeIfAbsent(table,
                    selected -> evaluationResources(s, resources, resource.kind(), selected)).get(resource.id());
            if(BuiltinAlarmTypes.ENGINE_UNAVAILABLE.equals(key.typeId()) ? engineResourceRetired(s,resource)
                    : BuiltinAlarmTypes.VALIDATION_FAILED.equals(key.typeId()) ? validationResourceRemoved(s,row.value())
                    : resourceRemoved(s,resource,captured))removed.add(resource);
            else if(sourceBindingChanged(s,row.value(),captured))superseded.add(key);
        }
        return new EvaluationPage(page.rows(),page.next(),removed,superseded);
    }
    private Map<String, Document> evaluationResources(ClientSession session, List<AlarmKey.Resource> resources,
            String kind, SystemCollections table) {
        var ids = resources.stream().filter(resource -> resource.kind().equals(kind)).map(AlarmKey.Resource::id)
                .collect(java.util.stream.Collectors.toSet());
        if (ids.isEmpty()) return Map.of();
        var stages = new ArrayList<Document>();
        stages.add(new Document("$match", new Document("_id", new Document("$in", List.copyOf(ids)))));
        stages.add(new Document("$limit", ids.size() + 1));
        if (table == SystemCollections.SOURCES) {
            stages.add(new Document("$project", new Document("kind", 1).append(MongoSourceIdentitySchema.FIELD, 1)));
        }
        stages.add(new Document("$project", new Document("_id", 0).append("row", MongoStartConfigRead.boundedValue())));
        var found = new HashMap<String, Document>();
        for (var result : table.on(db).aggregate(session, stages)) {
            if (result.get("row") instanceof Document saved && saved.get("_id") instanceof String id && ids.contains(id))
                found.put(id, saved);
        }
        return found;
    }
    @Override public EvaluationSnapshot evaluationSnapshot(AlarmKey after,int limit){return tx(null,false,false,s->{
        var definitions=new ArrayList<Definition>();var unavailable=new HashMap<String,RuleCapability>();String cursor=null;
        do{
            var page=evaluationRules(s,cursor,100);definitions.addAll(page.rows());unavailable.putAll(page.unavailableRules());cursor=page.nextId();
        }while(cursor!=null&&definitions.size()+unavailable.size()<1000);
        return new EvaluationSnapshot(new DefinitionPage(definitions,cursor,unavailable),evaluationStates(s,after,limit,false));
    });}
    @Override public Outcome saveDefinition(Definition before,Definition after,Access access) {
        Objects.requireNonNull(access);management(after,access);
        try{return tx(access,true,true,s->{if(before==null)definitionCapacity(s,after);if(after.header().active())validateDefinitionReferences(s,after);return outcome(definitions.stage(s,before,after));});}catch(Conflict conflict){maintenance.conflict();return Outcome.CONFLICT;}
    }
    @Override public Outcome saveReceiver(AlertReceiver before,AlertReceiver after,PrivateMaterial replacement,boolean retain,Access access) {
        Objects.requireNonNull(access);management(after,access);
        if(after.transport() instanceof AlertReceiver.HttpsJson generic)extensionCapability(new AlertChannelPolicy.Capability(generic.channelType(),1,AlertChannelPolicy.Family.OP_EXTERNAL));
        MongoAlertReceiverSecrets.Prepared prepared;
        if(retain){var captured=tx(access,false,false,s->definitions.captureReceiverForManagement(s,after.header().identity()));prepared=definitions.retainReceiverMaterial(after,captured);}
        else{try(var material=material(replacement)){prepared=definitions.prepareReceiver(after,material);}}
        try{return tx(access,true,true,s->{if(after.transport() instanceof AlertReceiver.HttpsJson generic)extensionCapability(new AlertChannelPolicy.Capability(generic.channelType(),1,AlertChannelPolicy.Family.OP_EXTERNAL));if(before==null)definitionCapacity(s,after);return outcome(definitions.stageReceiver(s,before,prepared));});}catch(Conflict conflict){maintenance.conflict();return Outcome.CONFLICT;}
    }
    private void management(Definition after,Access access){scope(after.header().identity().scope());if(after.header().deployment()!=host.deployment()
            ||!after.header().updatedBy().equals(access.subject()))throw stale("configuration-author");
        if(access.actor()==null&&(!Set.of("WRITE","ADMIN").contains(access.cloudGrantedScope())||after instanceof AlertReceiver||after instanceof Subscription))throw stale("cloud-external-configuration");}
    private void validateDefinitionReferences(ClientSession s,Definition value) {
        if(value instanceof Rule rule)for(var resource:rule.resources().selected())resource(s,resource,0,false);
        if(value instanceof Subscription route)for(var channel:route.channels())for(var receiver:channel.receivers()) {
            var current=definitions.captureReceiver(s,receiver).receiver();if(!channel.channelType().equals(current.transport().channelType()))throw stale("route-channel");
        }
        if(value instanceof Silence silence)for(var resource:silence.window().resources())resource(s,resource,0,false);
    }
    @Override public PreparedCandidate prepareCandidate(AlertTestCommand.Key key,AlertTestCommand.Parameters form,AlertReceiver.Transport transport,
            Identity existing,long revision,PrivateMaterial material,Set<PrivateField> retain,Access access) {
        Objects.requireNonNull(access);scope(key.scope());if(access.actor()==null||!key.actorPrincipal().equals(access.actor().principalKey()))throw stale("test-actor");
        if(!form.channelType().equals(transport.channelType()))throw stale("candidate-channel");
        Set<PrivateField> retained=Set.copyOf(retain);
        var captured=tx(access,false,false,s->{
            if(existing==null){if(form.receiver()!=null||!retained.isEmpty())throw stale("candidate-original-receiver");return null;}
            var receiver=definitions.captureReceiver(s,existing);
            if(form.receiver()==null||!existing.incarnation().equals(form.receiver().incarnation())||receiver.receiver().header().revision()!=form.receiver().expectedRevision()
                    ||receiver.receiver().bindingRevision()!=revision)throw stale("candidate-edit-baseline");return receiver;
        });
        var cipher=keys.refresh(new MongoReadBudget(Duration.ofSeconds(5)));
        try(var secret=retained.isEmpty()?material(material):retainedMaterial(captured,transport,material,retained,cipher)){
            var p=MongoAlertCandidateSecrets.prepare(key,form,transport,existing,revision,secret,cipher);
            return new PreparedCandidate(p.parameters(),p.target(),p.encrypted());
        }
    }
    @Override public Stored<AlertIntent.Record> admitTest(AlertIntent.Record candidate,Access access) {
        Objects.requireNonNull(access);if(access.actor()==null||!(candidate.frozen().identity() instanceof AlertIntent.Test test)
                ||!access.actor().equals(candidate.frozen().testAuthority()))throw stale("test-authority");
        var replay=tx(access,false,false,s->notifications.testIntent(s,test.command().key()));
        if(replay.isPresent()){
            var old=replay.get();AlertTestCommand.admit(host.deployment(),candidate.frozen().channel(),test.command().key(),test.command().parameters(),
                    ((AlertIntent.Test)old.value().frozen().identity()).command(),clock.instant());return new Stored<>(old.recordRevision(),old.value());
        }
        AlertTestCommand.admit(host.deployment(),candidate.frozen().channel(),test.command().key(),test.command().parameters(),null,clock.instant());
        if(!(candidate.frozen().target() instanceof AlertIntent.CandidateTarget candidateTarget))throw stale("test-candidate");
        try(var verified=MongoAlertCandidateSecrets.resolve(test.command(),candidateTarget,candidate.state().candidate(),keys.refresh(new MongoReadBudget(Duration.ofSeconds(5))))){ }
        return tx(access,true,false,s->{
            var old=notifications.testIntent(s,test.command().key());
            var admission=AlertTestCommand.admit(host.deployment(),candidate.frozen().channel(),test.command().key(),test.command().parameters(),
                    old.isEmpty()?null:((AlertIntent.Test)old.get().value().frozen().identity()).command(),test.command().acceptedAt());
            if(admission.replay()){var v=old.orElseThrow();return new Stored<>(v.recordRevision(),v.value());}
            AlertTestCommand.admit(host.deployment(),candidate.frozen().channel(),test.command().key(),test.command().parameters(),null,clock.instant());
            requireCapacity(true,true);admission("alert_delivery_intents",1);
            if(!admission.command().equals(test.command())||test.command().acceptedAt().isAfter(clock.instant())
                    ||Duration.between(test.command().acceptedAt(),clock.instant()).compareTo(Duration.ofSeconds(30))>0)throw stale("test-admission-time");
            validateIntent(s,candidate.frozen(),true,access);
            var minute=AlertTestQuota.minute(test.command().acceptedAt());var quota=notifications.quota(s,minute);
            List<AlertIntent.Record> recent=new MongoAlertReads(db,host.scope(),states,clock).testWindow(s,clock.instant());
            if(quota.isEmpty()&&recent.stream().anyMatch(v->AlertTestQuota.minute(v.frozen().createdAt()).equals(minute)))throw unreadable("missing-test-quota");
            var target=target(candidate.frozen());
            for(var v:recent)if(v.state().retained().stoppedAt()==null&&clock.instant().isBefore(v.frozen().deadline())) {
                boolean receiver=candidate.frozen().target() instanceof AlertIntent.CandidateTarget c&&c.existingReceiver()!=null
                        &&v.frozen().target() instanceof AlertIntent.CandidateTarget o&&c.existingReceiver().equals(o.existingReceiver());
                if(receiver||target(v.frozen()).equals(target))throw stale("test-target-busy");
            }
            var bucket=quota.map(MongoAlertNotificationCodec.Quota::value).orElseGet(()->AlertTestQuota.Bucket.empty(host.scope(),test.command().acceptedAt()));
            outcome(notifications.stageQuota(s,quota.orElse(null),bucket.accepted(access.actor().principalKey())));
            outcome(notifications.stageIntent(s,null,candidate));return new Stored<>(1,candidate);
        });
    }
    @Override public Outcome commit(Commit candidate){return commit(candidate,null);}
    @Override public Outcome commitAsCaller(Commit candidate,Access access){Objects.requireNonNull(access);return commit(candidate,access);}
    private Outcome commit(Commit c,Access access) {
        var request=c.state()==null?null:new MongoAlertWriteFacts.Request(c.state().after().snapshot().rule().key(),c.state().after().binding()==null?null:c.state().after().binding().ruleIdentity());
        try{return txWithHost(access,true,false,access==null?c.version():null,access==null&&c.state()!=null&&c.state().proof()!=null&&(c.state().proof().pipeline()!=null||c.state().proof().requireCurrent() instanceof EvaluationProof.PipelineOperationGuard),request,(s,checkedHost)->{
            boolean changed=false;
            if(c.version()!=null&&access!=null){
                var version=SystemCollections.CONFIGURATION_VERSION.on(db).find(s,new Document("_id",ConfigurationVersion.ID)).first();
                if(version==null||!Long.valueOf(c.version().configurationRevision()).equals(version.get("revision"))
                        ||!Long.valueOf(Math.incrementExact(c.version().alertFence())).equals(version.get(ConfigurationVersion.ALERT_FENCE)))throw new Conflict();
            }
            if(c.state()!=null){var v=c.state();
                boolean recovery=v.before()!=null && v.before().episode()!=null && v.before().episode().value().endedAt()==null
                        && (v.after().snapshot().recoverySince()!=null || v.after().episode()!=null && v.after().episode().value().endReason()==AlertSnapshot.EndReason.RECOVERED
                        || v.diagnosticSignal()!=null && v.diagnosticSignal().condition()==AlertSignal.Condition.GOOD);
                boolean newOccurrence=v.before()==null || v.before().snapshot().episodeSequence()<v.after().snapshot().episodeSequence();
                requireCapacity(false,newOccurrence || !recovery && c.kind()!=CommitKind.END && !v.transitions().isEmpty());
                if(!recovery && c.kind()!=CommitKind.END && !v.transitions().isEmpty())admission("alert_transitions",v.transitions().size());scope(v.after().snapshot().rule().key().scope());
                if(v.proof()!=null){
                    v.proof().requireCurrent().run();var original=v.proof().pipeline();var key=v.after().snapshot().rule().key();
                    if(v.proof().validation()!=null) {
                        if(original!=null || !BuiltinAlarmTypes.VALIDATION_FAILED.equals(key.typeId()))throw stale("validation-proof-resource");
                    }else if(original==null) {
                        if(!Set.of("source","cluster-storage").contains(key.resource().kind()))throw stale("operational-proof-resource");
                    }else if(!key.resource().kind().equals("pipeline")||!key.resource().id().equals(original.scope().pipelineId())
                            ||!key.resource().incarnation().equals(Long.toString(original.scope().stateGeneration()))
                            ||!((MongoPipelineIntentStore)domain.intents()).loadInTransaction(s,original.scope().pipelineId(),checkedHost.cache()).filter(original::equals).isPresent())throw stale("pipeline-producer-intent");
                }
                if(v.diagnosticSignal()!=null && v.after().operationalEvidence()!=null && v.after().operationalEvidence().version()==2
                        && v.proof()==null)throw stale("missing-operational-local-proof");
                if(c.kind()!=CommitKind.STATE_AND_PLAN&&c.kind()!=CommitKind.END)throw stale("state-command");
                if(c.kind()==CommitKind.END){
                    if(v.after().snapshot().enabled()||v.after().snapshot().status()==AlertSnapshot.Status.FIRING||v.before()==null||v.before().binding()==null)throw stale("administrative-end");
                    if(!Objects.equals(v.before().validationFault(),v.after().validationFault()))throw stale("validation-fault-substitution");
                    if(v.after().retiredAt()==null){
                        var previous=v.before().binding();var current=definitions.load(s,Kind.RULE,previous.ruleIdentity().id());
                        if(current.isPresent()&&current.get().definition() instanceof Rule rule&&rule.header().identity().equals(previous.ruleIdentity())
                                &&rule.matches(v.before().snapshot().rule().key()))throw stale("rule-still-enabled");
                    }else{
                        var previous=v.before().binding();
                        var rule=definitions.load(s,Kind.RULE,previous.ruleIdentity().id());
                        boolean retiredRule=retiredRule(v.before(),previous.ruleIdentity(),rule);
                        if(!retiredRule && !sourceBindingSuperseded(s,v.before())) {
                            var key=v.before().snapshot().rule().key();
                            if(BuiltinAlarmTypes.ENGINE_UNAVAILABLE.equals(key.typeId())) {
                                if(!engineResourceRetired(s,key.resource()))throw stale("engine-node-still-expected");
                            }else if(BuiltinAlarmTypes.VALIDATION_FAILED.equals(key.typeId())){
                                if(!validationResourceRemoved(s,v.before()))throw stale("validation-task-still-current");
                            }else requireResourceRemoved(s,key.resource());
                        }
                    }
                }
                else {
                    if(v.after().binding()==null)throw stale("state-rule-binding");
                    var member=v.after().binding();
                    var rule=definitions.load(s,Kind.RULE,member.ruleIdentity().id(),checkedHost.facts()).orElseThrow(()->stale("rule"));
                    if(!(rule.definition() instanceof Rule currentRule) || ruleCapability(currentRule).isPresent())
                        throw unreadable("rule-capability");
                    long expected=v.expectedRuleRevision()==null?member.evaluation().revision():v.expectedRuleRevision();
                    if(rule.definition().header().revision()!=expected)throw stale("rule-authoring-revision");
                    if(BuiltinAlarmTypes.VALIDATION_FAILED.equals(member.evaluation().key().typeId())){
                        if(access!=null)throw stale("validation-evaluation-authority");
                        validateValidationChange(s,v);
                    }
                    boolean engineStop=BuiltinAlarmTypes.ENGINE_UNAVAILABLE.equals(member.evaluation().key().typeId())
                            && v.diagnosticSignal()!=null && v.diagnosticSignal().condition()==AlertSignal.Condition.BAD;
                    if(engineStop && v.before()!=null && v.before().snapshot().status()==AlertSnapshot.Status.RESOLVED)
                        throw stale("resolved-engine-boot");
                    if(access==null)validateMember(s,member,true,rule,checkedHost.facts(),true,
                            recovery && v.diagnosticSignal()!=null && v.diagnosticSignal().condition()==AlertSignal.Condition.GOOD
                                    || v.diagnosticSignal()==null && v.after().episode()!=null
                                    && v.after().episode().value().endReason()==AlertSnapshot.EndReason.RECOVERED,
                            engineStop,v.after().validationFault());
                    else validateMember(s,member,true,false,false);
                }
                if(v.before()==null){admission("alert_instances",1);if(v.after().binding()!=null)requireDomainCapacity(s,v.after());}
                changed|=outcome(states.compareAndSetEnvelope(s,v.revision(),v.before(),v.after(),v.transitions(),v.diagnosticSignal(),clock,checkedHost.facts()))==Outcome.STAGED;
                if(v.proof()!=null)v.proof().requireCurrent().run();
            }
            for(var change:c.intents()){
                var before=change.before();var after=change.after();scope(after.frozen().identity().scope());
                if(before==null){boolean reminder=after.frozen().identity() instanceof AlertIntent.Business b && b.key().notification().kind()==DeliveryKey.Kind.REMINDER;
                    boolean recovery=after.frozen().identity() instanceof AlertIntent.Business b && b.key().notification().kind()==DeliveryKey.Kind.RECOVERY;
                    if(recovery)maintenance.writeAttempt("alert_delivery_intents",1);else admission("alert_delivery_intents",1);
                    requireCapacity(reminder,!recovery);}
                if(before==null&&after.frozen().validationSuccess()!=null)throw stale("event-requires-handoff-admission");
                if(before==null&&!(after.frozen().identity() instanceof AlertIntent.Business))throw stale("test-requires-admission");
                int prior=before==null?0:before.value().state().attemptsConsumed();
                boolean grants=after.state().attemptsConsumed()>prior;
                if(grants&&c.kind()!=CommitKind.PERMIT||c.kind()==CommitKind.PERMIT&&before==null)throw stale("permit-command");
                if(before!=null&&after.state().manualCycles()!=before.value().state().manualCycles()&&access==null)throw stale("manual-retry-actor");
                if(before==null && extension(after.frozen()))extensionCapability(after.frozen().channel());
                if(before==null||grants||before.value().state().manualCycles()!=after.state().manualCycles())validateIntent(s,after.frozen(),grants||before!=null&&before.value().state().manualCycles()!=after.state().manualCycles(),access);
                if(grants&&host.deployment()==AlertChannelPolicy.Deployment.ON_PREM){var limit=notifications.limit(s,target(after.frozen()));if(limit.isPresent()&&!limit.get().value().restrictionElapsed(clock.instant()))throw stale("target-not-before");}
                if(c.kind()==CommitKind.END&&(before==null||grants||!after.state().permitsStopped()))throw stale("administrative-stop");
                if(c.kind()==CommitKind.RESULT&&before!=null&&!before.value().state().owner().equals(after.state().owner()))throw stale("result-owner");
                Outcome staged=outcome(notifications.stageIntent(s,before==null?null:new MongoAlertDeliveryCodec.Stored(before.revision(),before.value()),after));changed|=staged==Outcome.STAGED;
                if(before!=null&&host.deployment()==AlertChannelPolicy.Deployment.ON_PREM)for(var attempt:after.state().attempts())if(attempt.protocol()!=null&&attempt.protocol().retryAfter()!=null){
                    var d=target(after.frozen());var current=notifications.limit(s,d);var value=current.isEmpty()?new AlertTargetLimit(d,attempt.protocol().retryAfter()):current.get().value().observe(d,attempt.protocol().retryAfter());
                    outcome(notifications.stageLimit(s,current.orElse(null),value));
                }
            }
            for(var v:c.schedules()){if(v.before()==null){
                boolean recovery=c.intents().stream().anyMatch(i->i.after().frozen().identity() instanceof AlertIntent.Business b
                        && b.key().notification().kind()==DeliveryKey.Kind.RECOVERY && v.after().key().contains(b.key()));
                if(recovery)maintenance.writeAttempt("alert_notification_schedules",1);else admission("alert_notification_schedules",1);
            }changed|=outcome(notifications.stageSchedule(s,v.before()==null?null:new MongoAlertScheduleCodec.Stored(v.before().revision(),v.before().value()),v.after()))==Outcome.STAGED;}
            return changed?Outcome.STAGED:Outcome.UNCHANGED;
        });}catch(Conflict conflict){maintenance.conflict();return Outcome.CONFLICT;}
    }
    @Override public Optional<ValidationHandoff> validationHandoff(ValidationReportAdmission.Start start,Instant completedAt){
        return tx(null,false,false,s->{
            var handoffs=validationHandoffs();var row=handoffs.completedRow(s,start,completedAt);
            if(row==null)return Optional.empty();
            var progress=handoffs.progress(row);
            return Optional.of(progress==null?new ValidationHandoff(false,false,null,false):
                    new ValidationHandoff(true,progress.nextDelivery()<progress.deliveryBatches(),
                            recoveryTarget(handoffs.recoveryTarget(s,start,progress)),progress.complete()));
        });
    }

    @Override public boolean freezeValidationHandoff(ValidationReportAdmission.Start start,Instant completedAt,PlanVersion version,
            List<AlertIntent.Record> deliveries,List<ValidationRecovery> recovery){
        requireValidationTargetLimit(deliveries, recovery);
        try{return txWithHost(null,true,false,Objects.requireNonNull(version),false,null,(s,reading)->{
            var handoffs=validationHandoffs();
            var row=handoffs.completedRow(s,start,completedAt);
            if(row==null)return false;
            if(handoffs.progress(row)!=null)return true;
            // Covered triggers need the current producer proof supplied by the transactional planner.
            if (!planning(s, reading.version()).coveredValidationTriggers(start).isEmpty()) {
                s.abortTransaction();
                return false;
            }
            freezeValidationTargets(s,handoffs,row,start,completedAt,deliveries,recovery);
            return true;
        });}catch(Conflict retry){return false;}
    }

    @Override public boolean freezeValidationHandoff(ValidationReportAdmission.Start start, Instant completedAt,
            Function<Planning, Optional<ValidationHandoffTargets>> planner) {
        Objects.requireNonNull(planner);
        try{return txWithHost(null,true,false,null,false,null,(session,reading)->{
            var handoffs = validationHandoffs();
            var row = handoffs.completedRow(session, start, completedAt);
            if (row == null || handoffs.progress(row) != null) {
                session.abortTransaction();
                return row != null;
            }
            var view = planning(session, reading.version());
            var planned = planner.apply(view);
            if (planned.isEmpty()) {
                session.abortTransaction();
                return false;
            }
            var targets = planned.orElseThrow();
            requireValidationTargetLimit(targets.deliveries(), targets.recovery());
            settleCoveredValidationTriggers(session, start, view);
            freezeValidationTargets(session, handoffs, row, start, completedAt, targets.deliveries(), targets.recovery());
            return true;
        });}catch(Conflict retry){return false;}
    }

    private void settleCoveredValidationTriggers(ClientSession session, ValidationReportAdmission.Start full, Planning view) {
        var covered = view.coveredValidationTriggers(full);
        if (covered.isEmpty() || !MongoValidationAdmissionStore.currentAlertTask(
                db, session, host.scope().clusterId(), covered.getFirst().value().validationFault().task())) return;
        for (var head : covered) {
            if (!states.settleValidationTrigger(session, head, full.sequence())) throw new Conflict();
        }
    }

    private static void requireValidationTargetLimit(List<AlertIntent.Record> deliveries, List<ValidationRecovery> recovery) {
        if(deliveries.size()>1000||recovery.size()>1000)throw stale("validation-handoff-target-limit");
    }

    private void freezeValidationTargets(ClientSession s, MongoValidationSuccessHandoffStore handoffs, Document row,
            ValidationReportAdmission.Start start, Instant completedAt, List<AlertIntent.Record> deliveries,
            List<ValidationRecovery> recovery) {
        var ids=new HashSet<AlertIntent.Identity>();
        var encoded=new ArrayList<Document>();
        for(var item:deliveries){
            var frozen=item.frozen();
            requireValidationEvent(start, completedAt, item, ids);
            validateIntent(s,frozen,false,null);
            encoded.add(MongoAlertDeliveryCodec.write(item,1));
        }
        var originalRounds=new HashSet<ValidationRecovery>();
        for(var target:recovery)if(!originalRounds.add(target)||!eligibleRecovery(s,start,target))
            throw stale("validation-recovery-original");
        handoffs.freeze(s,row,start,encoded,recovery.stream()
                .map(value->new Document("alarm",MongoAlertStateCodec.key(value.alarm())).append("episode",value.episode())).toList());
    }

    static void requireValidationEvent(ValidationReportAdmission.Start start, Instant completedAt,
            AlertIntent.Record item, Set<AlertIntent.Identity> ids) {
        var frozen = item.frozen();
        var event = frozen.validationSuccess();
        var original = start.task();
        if (event == null || !event.originalKey().equals(MongoValidationSuccessHandoffStore.key(start))
                || !event.completedAt().equals(completedAt) || !event.taskGeneration().equals(original.generation())
                || !event.fields().values().equals(Map.of("pipelineId", original.pipelineId(),
                        "taskId", original.taskId(), "runId", start.run().runId()))
                || item.state().attemptsConsumed() != 0 || !ids.add(frozen.identity()))
            throw stale("validation-event-original");
    }

    @Override public void advanceValidationDeliveries(ValidationReportAdmission.Start start,Instant completedAt){
        try{tx(null,true,false,s->{
            var handoffs=validationHandoffs();var row=handoffs.completedRow(s,start,completedAt);
            var progress=handoffs.progress(row);
            if(progress==null||progress.nextDelivery()==progress.deliveryBatches())return null;
            var pending=new ArrayList<AlertIntent.Record>();
            for(var document:handoffs.deliveryBatch(s,start,progress)){
                var value=MongoAlertDeliveryCodec.readAny(host.scope(),document).value();
                requireCapacity(false,true);
                var identity=value.frozen().identity();
                var original=notifications.intent(s,identity);
                if(original.isPresent()){
                    if(!original.get().value().frozen().equals(value.frozen()))throw stale("validation-event-substitution");
                    continue;
                }
                // Establish the original semantic limit before the first intent names this target.
                if(host.deployment()==AlertChannelPolicy.Deployment.ON_PREM)ensureTargetHead(s,value.frozen());
                pending.add(value);
            }
            for(var value:pending){
                admission("alert_delivery_intents",1);
                // Dispatch rechecks current binding and may stop a revoked delivery without choosing another target.
                outcome(notifications.stageIntent(s,null,value));
            }
            handoffs.advance(s,row,false);
            return null;
        });}catch(Conflict retry){maintenance.conflict();}
    }

    @Override public void advanceValidationRecovery(ValidationReportAdmission.Start start,Instant completedAt,ValidationRecovery recovery){
        tx(null,true,false,s->{
            var handoffs=validationHandoffs();var row=handoffs.completedRow(s,start,completedAt);
            var progress=handoffs.progress(row);
            if(progress!=null&&recovery.equals(recoveryTarget(handoffs.recoveryTarget(s,start,progress)))
                    && !eligibleRecovery(s,start,recovery))handoffs.advance(s,row,true);
            return null;
        });
    }

    private MongoValidationSuccessHandoffStore validationHandoffs(){return new MongoValidationSuccessHandoffStore(db,host.scope().clusterId());}

    private static ValidationRecovery recoveryTarget(Document row){
        return row==null?null:new ValidationRecovery(MongoAlertStateCodec.readKey(row.get("alarm",Document.class)),row.getLong("episode"));
    }

    private boolean eligibleRecovery(ClientSession s,ValidationReportAdmission.Start start,ValidationRecovery target){
        if(!host.scope().equals(target.alarm().scope())||!BuiltinAlarmTypes.VALIDATION_FAILED.equals(target.alarm().typeId()))
            throw stale("foreign-validation-fault");
        var before=states.loadEnvelope(s,target.alarm()).map(MongoAlertStateEnvelope.Stored::value).orElse(null);
        if(before==null||before.retiredAt()!=null||before.snapshot().status()!=AlertSnapshot.Status.FIRING
                ||before.snapshot().episodeSequence()!=target.episode()||before.validationFault()==null||before.binding()==null
                ||!before.validationFault().canRecover(start.sequence()))return false;
        var task=before.validationFault().task();
        if(!task.pipelineId().equals(start.task().pipelineId())||!task.taskId().equals(start.task().taskId())
                ||!task.generation().equals(start.task().generation())
                ||!MongoValidationAdmissionStore.currentAlertTask(db,s,host.scope().clusterId(),task))return false;
        var binding=before.binding();
        return definitions.load(s,Kind.RULE,binding.ruleIdentity().id()).map(MongoAlertConfigurationCodec.Stored::definition)
                .filter(value->value instanceof Rule r&&r.header().identity().equals(binding.ruleIdentity())
                        &&r.evaluationRevision()==binding.evaluation().revision()&&r.matches(target.alarm())).isPresent();
    }

    @Override public Planning planning(){return tx(null,false,false,s->planning(s,planningVersion(s)));}
    @Override public Optional<Planning> planningIfConfigurationChanged(long revision) {
        boolean same = poll((session, version) -> {
            ConfigurationVersion.validateAlertState(version, true);
            return version.getLong("revision") == revision;
        });
        return same ? Optional.empty() : Optional.of(planning());
    }

    @Override public Optional<Planning> planningIfVersionChanged(PlanVersion expected) {
        Objects.requireNonNull(expected);
        boolean same = poll((session, version) -> {
            ConfigurationVersion.validateAlertState(version, true);
            return version.getLong(REVISION_FIELD) == expected.configurationRevision()
                    && version.getLong(ConfigurationVersion.ALERT_FENCE) == expected.alertFence();
        });
        return same ? Optional.empty() : Optional.of(planning());
    }

    private Document planningVersion(ClientSession session){
        var version=SystemCollections.CONFIGURATION_VERSION.on(db).find(session,new Document("_id",ConfigurationVersion.ID)).first();
        ConfigurationVersion.validateAlertState(version,true);return version;
    }

    @Override public boolean deliveryIntentsEmpty() {
        // Any row retains the original scoped checks, even when its ID or format is unknown.
        return poll(true, null, (session, current) -> current.deliveryIntentsEmpty() != null
                ? current.deliveryIntentsEmpty()
                : SystemCollections.ALERT_DELIVERY_INTENTS.on(db).find(session)
                        .hintString("_id_").projection(new Document("_id",1)).limit(1).first()==null);
    }

    private <T> T poll(java.util.function.BiFunction<ClientSession, Document, T> read) {
        // Distinguish planning probes from node lifecycle reads that use the same host aggregate.
        return poll(false, "tapstate.alert.planning.poll", (session, current) -> read.apply(session, current.version()));
    }

    private <T> T poll(boolean includeDelivery, String comment,
            java.util.function.BiFunction<ClientSession, HostReading, T> read) {
        host.locallyActive().run();
        var verified = domain.currentAlertSchema();
        var budget = new MongoReadBudget(Duration.ofSeconds(10));
        java.util.function.BiFunction<ClientSession, HostReading, T> checked = (session, current) -> {
            domain.requireVerifiedAlertSchema(current.marker());
            T value = read.apply(session, current);
            domain.requireVerifiedAlertSchema(verified);
            host.locallyActive().run();
            return value;
        };
        return domain.alertPollingRead(budget, session -> {
            host.locallyActive().run();
            var facts = bindings.admittedAlertHost(session, includeDelivery, budget, comment);
            return facts == null ? null : checked.apply(session, admittedHost(facts));
        }, session -> checked.apply(session, currentHost(session, false, includeDelivery)));
    }

    private Planning planning(ClientSession s,Document version){
        var budget=new PlanningBudget();
        var unavailable=new HashMap<String,RuleCapability>();var defs=new ArrayList<Definition>();for(var kind:Kind.values()){defs.addAll(definitionSnapshot(s,kind,unavailable));if(defs.size()+unavailable.values().stream().filter(v->v.reason()==AlarmTypeCatalog.Availability.UNSUPPORTED_RECORD_VERSION).count()>1000)throw unreadable("planning-definitions-budget");}
        for(var definition:defs)budget.charge(MongoAlertConfigurationCodec.write(definition,0));
        for(var issue:unavailable.values())budget.charge(new Document("ruleId",issue.ruleId()).append("reason",issue.reason().name()).append("recordVersion",issue.recordVersion()));
        var heads=new ArrayList<Stored<AlertStateRecord.Head>>();AlarmKey cursor=null;
        do{var page=new MongoAlertReads(db,host.scope(),states,clock).evaluationStates(s,cursor,100);heads.addAll(page.rows());cursor=page.next();
            if(heads.size()>1000||heads.size()==1000&&cursor!=null)throw unreadable("planning-states-budget");}while(cursor!=null);
        for(var head:heads){budget.charge(MongoAlertStateEnvelope.head(head.value(),head.revision()));if(head.value().episode()!=null)budget.charge(MongoAlertStateEnvelope.episode(head.value().episode()));}
        var schedules=new LinkedHashMap<AlertSchedule.Key,Stored<AlertSchedule.Record>>();boolean isolated=false;
        var low=MongoAlertDeliveryCodec.scope(host.scope()).append("subjectKind",new org.bson.types.MinKey());
        var high=MongoAlertDeliveryCodec.scope(host.scope()).append("subjectKind",new org.bson.types.MaxKey());
        // Unretired schedules always store cleanupAt == null, so alert_cleanup skips retired history in _id order.
        var rows=SystemCollections.ALERT_NOTIFICATION_SCHEDULES.on(db).find(s,
                new Document("_id.authorityId",host.scope().authorityId())
                        .append("_id.clusterId",host.scope().clusterId())
                        .append("cleanupAt",null)
                        .append("_id",new Document("$gte",low).append("$lte",high))
                        .append("batch",null).append("retiredAt",null))
                .hintString("alert_cleanup").limit(1001);
        int roots=0;try(var iterator=rows.iterator()){while(iterator.hasNext()){var row=iterator.next();if(++roots>1000)throw unreadable("planning-schedules-budget");budget.charge(row);
            try{var id=row.get("_id",Document.class);var key=MongoAlertReads.scheduleKey(id);var v=MongoAlertScheduleCodec.read(key,row);schedules.put(key,new Stored<>(v.recordRevision(),v.value()));}
            catch(TapstateException failure){if(failure.code()!=IoError.DOCUMENT_UNREADABLE)throw failure;isolated=true;}
            catch(IllegalArgumentException|NullPointerException malformed){isolated=true;}
        }}
        var intents=new LinkedHashMap<DeliveryKey,Stored<AlertIntent.Record>>();var episodes=new HashMap<FrozenGroupPolicy.Member,AlertStateRecord.Episode>();
        for(var row:List.copyOf(schedules.values())){try{
            for(var member:row.value().members())if(!episodes.containsKey(member.episodeMember())){var episode=states.episodeEnvelope(s,member.evaluation().key(),member.episode()).orElseThrow(()->unreadable("planning-episode"));budget.charge(MongoAlertStateEnvelope.episode(episode));episodes.put(member.episodeMember(),episode);}
            for(var key:row.value().protectedIntents()){
                planningIntent(s,key,intents,budget);
                if(key.notification().kind()==DeliveryKey.Kind.FAULT||key.notification().kind()==DeliveryKey.Kind.REMINDER){
                    var batchKey=AlertSchedule.Key.forDelivery(AlertSchedule.SubjectKind.GROUP,key);var batch=notifications.schedule(s,batchKey);
                    if(batch.isEmpty())throw unreadable("planning-batch");
                    if(batch.isPresent()&&!schedules.containsKey(batchKey)){
                        budget.charge(MongoAlertScheduleCodec.write(batch.get().value(),batch.get().recordRevision()));schedules.put(batchKey,new Stored<>(batch.get().recordRevision(),batch.get().value()));
                        var disposition=batch.get().value().disposition();if(disposition!=null&&disposition.successor()!=null)planningIntent(s,disposition.successor(),intents,budget);
                    }
                }
            }
        }catch(TapstateException failure){if(failure.code()!=IoError.DOCUMENT_UNREADABLE)throw failure;isolated=true;schedules.remove(row.value().key());}}
        for(var head:heads)if(head.value().episode()!=null)episodes.put(new FrozenGroupPolicy.Member(head.value().snapshot().rule().key(),head.value().episode().value().number()),head.value().episode());
        var limits=new HashMap<AlertTargetLimit.Domain,AlertTargetLimit>();
        for(var d:defs)if(d instanceof AlertReceiver receiver&&receiver.header().active()&&receiver.enabled())for(var target:AlertTargetIdentity.domains(host.scope(),receiver.transport()).values())notifications.limit(s,target).ifPresent(v->limits.put(target,v.value()));
        var dependencies=new HashSet<Dependency>();var active=heads.stream().map(v->v.value().snapshot()).filter(v->v.status()==AlertSnapshot.Status.FIRING).toList();
        var edges=new HashSet<AlertInhibitionPolicy.Edge>();for(var def:defs)if(def instanceof Subscription route)edges.addAll(route.inhibition());
        int pairs=0;for(var root:active)for(var dependent:active)if(!root.rule().key().typeId().equals(dependent.rule().key().typeId())
                &&edges.contains(new AlertInhibitionPolicy.Edge(root.rule().key().typeId(),dependent.rule().key().typeId()))){
            if(++pairs>10000)throw unreadable("planning-dependency-budget");
            if(dependency(s,root.rule().key(),dependent.rule().key(),false))dependencies.add(new Dependency(root.rule().key(),dependent.rule().key()));
        }
        return new Planning(new PlanVersion(version.getLong("revision"),version.getLong(ConfigurationVersion.ALERT_FENCE)),host,defs,heads,List.copyOf(schedules.values()),intents,episodes,limits,dependencies,isolated,unavailable);
    }
    private void planningIntent(ClientSession s,DeliveryKey key,Map<DeliveryKey,Stored<AlertIntent.Record>> intents,PlanningBudget budget){
        if(intents.containsKey(key))return;if(intents.size()>=1000)throw unreadable("planning-intents-budget");
        var value=notifications.requiredIntent(s,new AlertIntent.Business(key),1);budget.charge(MongoAlertDeliveryCodec.write(value.value(),value.recordRevision()));
        intents.put(key,new Stored<>(value.recordRevision(),value.value()));
    }
    private static final class PlanningBudget {
        private long bytes;
        void charge(Document row){bytes+=MongoAlertConfigurationCodec.size(row);if(bytes>16*1024*1024)throw unreadable("planning-bytes-budget");}
    }
    private void requireResourceRemoved(ClientSession s,AlarmKey.Resource resource){
        if(!resourceRemoved(s,resource))throw stale("resource-still-active-or-unproven");
    }
    private boolean sourceBindingSuperseded(ClientSession session,AlertStateRecord.Head head) {
        return head.operationalEvidence()!=null && head.operationalEvidence().version()==2
                && AlertOperationDomain.supported(head.snapshot().rule().key()) && sourceBindingChanged(session,head);
    }
    private static boolean retiredRule(AlertStateRecord.Head head,AlertConfiguration.Identity identity,
            Optional<MongoAlertConfigurationCodec.Stored> rule){
        if(BuiltinAlarmTypes.retired(head.snapshot().rule().key().typeId()))return true;
        return rule.isEmpty()||!rule.orElseThrow().definition().header().identity().equals(identity)
                ||!rule.orElseThrow().definition().header().active();
    }
    private boolean sourceBindingChanged(ClientSession session,AlertStateRecord.Head head) {
        return sourceBindingChanged(session, head, null);
    }
    private boolean sourceBindingChanged(ClientSession session,AlertStateRecord.Head head,Document captured) {
        var resource=head.snapshot().rule().key().resource();
        if(!resource.kind().equals("source") || head.binding()==null || head.binding().sourceBindingRevision()<1)return false;
        var row=captured!=null?captured:SystemCollections.SOURCES.on(db).find(session,new Document("_id",resource.id())).first();
        if(row==null)return false;
        var actual=MongoSourceIdentity.read(row).binding();
        if(!actual.incarnation().equals(resource.incarnation()))return false;
        if(actual.bindingRevision()<head.binding().sourceBindingRevision())throw unreadable("source-binding-went-backwards");
        return actual.bindingRevision()>head.binding().sourceBindingRevision();
    }
    private boolean resourceRemoved(ClientSession s,AlarmKey.Resource resource){
        return resourceRemoved(s,resource,null);
    }
    private boolean resourceRemoved(ClientSession s,AlarmKey.Resource resource,Document captured){
        if(resource.kind().equals("pipeline")){
            var row=captured!=null?captured:SystemCollections.OPERATOR_GENERATIONS.on(db).find(s,new Document("_id",resource.id())).first();
            if(row==null)throw unreadable("missing-retained-pipeline-identity");
            var mapping=MongoPipelineStateMappings.decode(resource.id(),row);
            return mapping.phase()!=PipelineStateMapping.Phase.ACTIVE||!Long.toString(mapping.stateGeneration()).equals(resource.incarnation());
        }else if(resource.kind().equals("source")){
            var row=captured!=null?captured:SystemCollections.SOURCES.on(db).find(s,new Document("_id",resource.id())).first();
            return row==null||!MongoSourceIdentity.read(row).binding().incarnation().equals(resource.incarnation());
        }else if(resource.kind().equals("srs-log")){
            var cache = bindings.cachePreparationForTransaction(s).orElseThrow(() -> stale("cache-binding")).authScope();
            return bindingRemoved(resource.incarnation(), cache.cacheIncarnation(), cache.bindingVersion());
        }else if(resource.kind().equals("cluster-storage")){
            if(resource.id().equals("cache")) {
                var current=bindings.cachePreparationForTransaction(s).orElseThrow(()->stale("cache-binding"));
                return bindingRemoved(resource.incarnation(),current.authScope().cacheIncarnation(),current.authScope().bindingVersion());
            }
            var current=bindings.loadForTransaction(s).orElseThrow(()->stale("master-binding"));
            if(!current.defaultSourceId().equals(resource.id()))return true;
            var row=SystemCollections.SOURCES.on(db).find(s,new Document("_id",resource.id())).first();
            if(row==null)return true;
            var actual=MongoSourceIdentity.read(row).binding();
            return bindingRemoved(resource.incarnation(),actual.incarnation(),actual.bindingRevision());
        }else if(resource.kind().equals("cluster-node")){
            var proof=host.resourceEvidence().apply(resource).orElse(null);
            if(proof instanceof NodeEvidence node){nodeResource(s,resource,node);return !node.expected();}
            throw stale("node-lifecycle-unavailable");
        }else return false;
    }
    private static boolean bindingRemoved(String recorded,String incarnation,long revision) {
        String prefix=incarnation+":";if(!recorded.startsWith(prefix))return true;
        long previous;
        try{previous=Long.parseLong(recorded.substring(prefix.length()));}
        catch(NumberFormatException invalid){throw unreadable("storage-binding-revision");}
        if(previous<1 || revision<previous)throw unreadable("storage-binding-went-backwards");
        return revision>previous;
    }
    private static boolean extension(AlertIntent.Frozen frozen){return frozen.target() instanceof AlertIntent.ReceiverTarget r&&r.transport() instanceof AlertReceiver.HttpsJson
            ||frozen.target() instanceof AlertIntent.CandidateTarget c&&c.transport() instanceof AlertReceiver.HttpsJson;}
    private void extensionCapability(AlertChannelPolicy.Capability channel){if(!host.availableChannels().contains(channel))throw new TapstateException(AlertError.CHANNEL_UNAVAILABLE,Map.of("channel",channel.typeId(),"phase","format-admission"),null);}
    private void validateIntent(ClientSession s,AlertIntent.Frozen f,boolean grant,Access access) {
        scope(f.identity().scope());if(f.retention().deployment()!=host.deployment())throw stale("intent-profile");
        if(f.route() instanceof AlertIntent.ConfiguredRoute r&&!definitions.fenceSubscriptionBinding(s,r.identity(),r.bindingRevision()))throw stale("subscription-binding");
        if(f.target() instanceof AlertIntent.ReceiverTarget r){var captured=definitions.captureReceiver(s,r.identity());if(!AlertIntent.ReceiverTarget.capture(captured.receiver()).equals(r)||!definitions.fenceReceiverUse(s,captured))throw stale("receiver-binding");}
        else if(f.target() instanceof AlertIntent.CandidateTarget c){
            if(f.testAuthority()==null||access==null||!f.testAuthority().equals(access.actor()))throw stale("test-caller-continuation");
            if(c.existingReceiver()!=null){var saved=definitions.captureReceiver(s,c.existingReceiver());if(saved.receiver().bindingRevision()!=c.receiverBindingRevision()
                    ||((AlertIntent.Test)f.identity()).command().parameters().receiver().expectedRevision()!=saved.receiver().header().revision()
                    ||!definitions.fenceReceiverUse(s,saved))throw stale("candidate-receiver-binding");}
        } else if(!f.route().equals(host.managedRoute())||!f.target().equals(host.managedTarget())||host.deployment()!=AlertChannelPolicy.Deployment.CLOUD_MANAGED)throw stale("managed-sdk-profile");
        var notificationKind=f.identity() instanceof AlertIntent.Business business?business.key().notification().kind():null;
        for(var member:f.members()){
            validateMember(s,member,grant,notificationKind==DeliveryKey.Kind.RECOVERY,
                    notificationKind==DeliveryKey.Kind.FAULT||notificationKind==DeliveryKey.Kind.REMINDER);
            if(member.episode()>0){var episode=states.episodeEnvelope(s,member.evaluation().key(),member.episode()).orElseThrow(()->stale("episode"));
                if(!episode.originalBinding().equals(member.evaluation()))throw stale("episode-binding");
                requireCloudNotificationSeverity(episode.value().severity());
                if(grant&&f.identity() instanceof AlertIntent.Business business){
                    var kind=business.key().notification().kind();
                    if(kind==DeliveryKey.Kind.FAULT||kind==DeliveryKey.Kind.REMINDER){var head=states.loadEnvelope(s,member.evaluation().key()).orElseThrow(()->stale("current-episode")).value();
                        if(!head.snapshot().enabled()||head.snapshot().status()!=AlertSnapshot.Status.FIRING||head.snapshot().episode()==null
                                ||head.snapshot().episode().number()!=member.episode()||!head.snapshot().rule().equals(member.evaluation()))throw stale("episode-no-longer-active");
                    }else if(kind==DeliveryKey.Kind.RECOVERY&&episode.value().endReason()!=AlertSnapshot.EndReason.RECOVERED)throw stale("recovery-evidence");
                }
            }
        }
        if(grant&&f.identity() instanceof AlertIntent.Business)requireNotificationEligibility(s,f);
        if(host.deployment()==AlertChannelPolicy.Deployment.ON_PREM&&(f.validationSuccess()==null||grant))ensureTargetHead(s,f);
        if(grant&&!host.availableChannels().contains(f.channel()))throw new TapstateException(AlertError.CHANNEL_UNAVAILABLE,Map.of("channel",f.channel().typeId(),"phase","permission"),null);
        if(grant&&!clock.instant().isBefore(f.deadline()))throw stale("intent-deadline");
        target(f);
    }
    private void validateMember(ClientSession s,AlertIntent.Member member,boolean fence,boolean recovery,boolean engineStop) {
        validateMember(s,member,fence,definitions.load(s,Kind.RULE,member.ruleIdentity().id()).orElseThrow(()->stale("rule")),
                null,false,recovery,engineStop,null);
    }
    private void validateMember(ClientSession s,AlertIntent.Member member,boolean fence,MongoAlertConfigurationCodec.Stored current,
            MongoAlertWriteFacts facts,boolean reuse,boolean recovery,boolean engineStop,ValidationFaultEvidence proposedValidation) {
        if(!(current.definition() instanceof Rule r)||BuiltinAlarmTypes.retired(r.typeId())||!r.header().identity().equals(member.ruleIdentity())||!r.header().active()||!r.enabled()
                ||!AlertOperationDomain.belongs(member.ruleIdentity().incarnation(),member.evaluation().key())||r.evaluationRevision()!=member.evaluation().revision()||!r.matches(member.evaluation().key())||!(reuse?definitions.fenceChecked(s,r,current):definitions.fence(s,r)))throw stale("rule-binding");
        var key=member.evaluation().key();
        if(key.resource().kind().equals(CLUSTER_NODE_KIND)){
            var proof=host.resourceEvidence().apply(key.resource()).orElseThrow(()->stale("member-proof"));
            if(!(proof instanceof NodeEvidence node)||!node.producerIncarnation().equals(member.evaluation().producerIncarnation()))
                throw stale("member-producer");
            if(!node.expected() && recovery && BuiltinAlarmTypes.ENGINE_UNAVAILABLE.equals(key.typeId()))
                requireEngineSuccessor(s,node);
            else {
                if(!node.expected())throw stale("retired-member");
                nodeResource(s,key.resource(),node,engineStop && BuiltinAlarmTypes.ENGINE_UNAVAILABLE.equals(key.typeId()));
            }
        }else if(BuiltinAlarmTypes.VALIDATION_FAILED.equals(key.typeId())){
            var validation=proposedValidation;
            if(validation==null)validation=states.loadEnvelope(s,key).map(value->value.value().validationFault()).orElse(null);
            if(validation==null||!key.resource().equals(validation.task().resource())
                    || !MongoValidationAdmissionStore.currentAlertTask(db,s,host.scope().clusterId(),validation.task()))
                throw stale("validation-task-generation");
        }else resource(s,key.resource(),member.sourceBindingRevision(),fence,facts);
    }
    private boolean validationResourceRemoved(ClientSession session,AlertStateRecord.Head head){
        var original=head.validationFault();
        return original!=null&&!MongoValidationAdmissionStore.currentAlertTask(db,session,host.scope().clusterId(),original.task());
    }
    private void validateValidationChange(ClientSession session,StateChange change){
        var after=change.after().validationFault();
        if(after==null)throw stale("missing-validation-fault");
        var handoffs=new MongoValidationSuccessHandoffStore(db,host.scope().clusterId());
        if(!handoffs.enabled(session))throw stale("validation-handoff-not-prepared");
        var proof=checkedValidationProof(change);
        if (proof == null) return;
        var scheduleOrder = proof.input().scheduleOrder();
        if (scheduleOrder != null && !MongoValidationAdmissionStore.currentAlertTask(
                db, session, host.scope().clusterId(), after.task(), scheduleOrder.revision()))
            throw stale("validation-schedule-revision");
        if (!proof.input().completed()) return;
        var original=proof.completion();
        if(proof.episode()!=null){
            var recovery=new ValidationRecovery(change.after().snapshot().rule().key(),proof.episode());
            var row=handoffs.completedRow(session,original,proof.completedAt());
            var progress=handoffs.progress(row);
            if(progress==null||!recovery.equals(recoveryTarget(handoffs.recoveryTarget(session,original,progress)))
                    ||!eligibleRecovery(session,original,recovery))throw stale("validation-recovery-round");
        }
        if(!sameValidationCompletion(host.scope(), original, after.task(), proof.input(), proof.completedAt())
                || !handoffs.confirmsCompletion(session,original,proof.completedAt()))
            throw stale("unproven-validation-completion");
    }

    static ValidationEvaluation checkedValidationProof(StateChange change) {
        var after = change.after().validationFault();
        var before = change.before() == null ? null : change.before().validationFault();
        var proof = change.proof() == null ? null : change.proof().validation();
        var signal = change.diagnosticSignal();
        if (signal == null) {
            if (!after.equals(before)) throw stale("validation-fault-substitution");
            return null;
        }
        if (proof == null || !after.equals(proof.input().apply(before))
                || signal.condition() != (proof.input().completed() ? AlertSignal.Condition.GOOD : AlertSignal.Condition.BAD)
                || !signal.observedAt().equals(proof.input().observedAt()))
            throw stale("validation-evidence-mismatch");
        return proof;
    }

    static boolean sameValidationCompletion(AlarmKey.Scope scope, ValidationReportAdmission.Start original,
            ValidationFaultEvidence.Task task, AlertInput.Validation input, Instant completedAt) {
        return original.task().clusterId().equals(scope.clusterId())
                && original.task().pipelineId().equals(task.pipelineId())
                && original.task().taskId().equals(task.taskId())
                && original.task().generation().equals(task.generation())
                && original.run().mode() == io.tapstate.core.validation.ValidationMode.FULL
                && original.sequence() == input.sequence()
                && original.run().runId().equals(input.runId())
                && completedAt.equals(input.originalAt());
    }
    private void requireCloudNotificationSeverity(AlarmSeverity severity){
        if(host.deployment()==AlertChannelPolicy.Deployment.CLOUD_MANAGED&&severity==AlarmSeverity.WARNING)
            throw stale("cloud-warning-local-only");
    }
    private void requireDomainCapacity(ClientSession session,AlertStateRecord.Head head) {
        var key=head.snapshot().rule().key();String rule=head.binding().ruleIdentity().incarnation();
        if(key.qualifier().equals(rule))return;
        if(!AlertOperationDomain.belongs(rule,key) || head.operationalEvidence()==null || head.operationalEvidence().version()!=2)throw stale("operation-domain-key");
        var lower=MongoAlertStateCodec.key(key);lower.put("qualifier",rule);
        var upper=new Document(lower);upper.put("qualifier",rule+"\uffff");
        long retained=SystemCollections.ALERT_INSTANCES.on(db).countDocuments(session,new Document("_id",new Document("$gte",lower).append("$lt",upper)),
                new com.mongodb.client.model.CountOptions().limit(AlertOperationDomain.MAX_RETAINED+1));
        if(retained>=AlertOperationDomain.MAX_RETAINED)throw new TapstateException(AlertError.INVALID_CONFIGURATION,
                Map.of("field","operationDomains","reason","capacity"),null);
    }
    private void ensureTargetHead(ClientSession s,AlertIntent.Frozen value){
        var d=target(value);var retained=notifications.limit(s,d);
        if(retained.isPresent()){if(!notifications.fenceLimit(s,retained.orElseThrow()))throw new Conflict();return;}
        for(var original:new MongoAlertReads(db,host.scope(),states,clock).intentSnapshot(s,1000))if(target(original.frozen()).equals(d))throw unreadable("missing-original-target-limit");
        outcome(notifications.stageLimit(s,null,new AlertTargetLimit(d,value.createdAt())));
    }
    private AlertTargetLimit.Domain target(AlertIntent.Frozen f) {
        AlertReceiver.Transport transport=f.target() instanceof AlertIntent.ReceiverTarget r?r.transport():f.target() instanceof AlertIntent.CandidateTarget c?c.transport():null;
        if(transport!=null){var d=AlertTargetIdentity.domains(host.scope(),transport).get(f.identity().targetId());if(d==null)throw stale("semantic-target");return d;}
        var sdk=(AlertIntent.SdkTarget)f.target();if(!sdk.logicalTargetId().equals(f.identity().targetId()))throw stale("sdk-target");
        return new AlertTargetLimit.Domain(host.scope(),f.channel().typeId(),sdk.logicalTargetId(),sdk.clusterBinding());
    }
    private void resource(ClientSession s,AlarmKey.Resource r,long bindingRevision,boolean fence) {
        resource(s,r,bindingRevision,fence,null);
    }
    private void resource(ClientSession s,AlarmKey.Resource r,long bindingRevision,boolean fence,MongoAlertWriteFacts facts) {
        if(r.kind().equals("source")){
            Document row=facts==null?SystemCollections.SOURCES.on(db).find(s,new Document("_id",r.id())).first():facts.row(SystemCollections.SOURCES,r.id());if(row==null)throw stale("source");
            var id=MongoSourceIdentity.read(row).binding();if(!id.incarnation().equals(r.incarnation())||bindingRevision>0&&id.bindingRevision()!=bindingRevision)throw stale("source-incarnation");
            if(fence&&!(facts==null?artifacts.fenceSourceBinding(s,id):artifacts.fenceSourceBinding(s,id,facts,row)))throw stale("source-binding");
        } else if(r.kind().equals("pipeline")){
            var state=MongoPipelineStateMappings.decode(r.id(),facts==null?SystemCollections.OPERATOR_GENERATIONS.on(db).find(s,new Document("_id",r.id())).first():facts.row(SystemCollections.OPERATOR_GENERATIONS,r.id()));
            if(state.phase()!=PipelineStateMapping.Phase.ACTIVE||!Long.toString(state.stateGeneration()).equals(r.incarnation()) )throw stale("pipeline-incarnation");
            if(facts==null) { if(artifacts.getInTransaction(s,r.id()).isEmpty())throw stale("pipeline-incarnation"); }
            else {
                Document found=null;
                for(var table:MongoAlertWriteFacts.ARTIFACTS) {
                    var row=facts.row(table,r.id());if(row==null)continue;
                    if(found!=null||!List.of("source","pipeline","transform","view","serve").get(MongoAlertWriteFacts.ARTIFACTS.indexOf(table)).equals(row.get("kind"))){artifacts.getInTransaction(s,r.id());throw new IllegalStateException("original resource read must reject inconsistent rows");}found=row;
                }
                if(found==null)throw stale("pipeline-incarnation");artifacts.decode(found);
            }
        } else if(r.kind().equals("cluster")){if(!r.id().equals(host.scope().clusterId())||!r.incarnation().equals(host.setup().installationId()))throw stale("cluster-incarnation");}
        else if (r.kind().equals("srs-log")) {
            var cache = bindings.cachePreparationForTransaction(s).orElseThrow(() -> stale("cache-binding")).authScope();
            if (!r.incarnation().equals(cache.cacheIncarnation() + ":" + cache.bindingVersion())) throw stale("cache-binding");
        }
        else if(r.kind().equals("cluster-node")||r.kind().equals("cluster-storage")) {
            var proof=host.resourceEvidence().apply(r).orElseThrow(()->stale("resource-capability-unavailable"));if(!r.equals(proof.resource()))throw stale("foreign-resource-proof");
            if(proof instanceof NodeEvidence n){nodeResource(s,r,n);if(!n.expected())throw stale("retired-member");}
            else if(proof instanceof StorageEvidence storage){
                if(storage.role()==StorageRole.CACHE){var prepared=bindings.cachePreparationForTransaction(s).orElseThrow(()->stale("cache-binding"));
                    if(!storage.cache().equals(prepared.authScope())||!r.id().equals("cache")||!r.incarnation().equals(storage.cache().cacheIncarnation()+":"+storage.cache().bindingVersion()))throw stale("cache-binding");}
                else {var actual=bindings.loadForTransaction(s).orElseThrow(()->stale("master-binding"));var id=storage.master();
                    if(!actual.defaultSourceId().equals(id.sourceId())||!r.id().equals(id.sourceId())||!r.incarnation().equals(id.incarnation()+":"+id.bindingRevision())
                            ||!artifacts.fenceSourceBinding(s,id))throw stale("master-binding");}
            } else throw stale("unsupported-resource-proof");
        }
        else throw stale("unsupported-resource-proof");
    }
    private boolean engineResourceRetired(ClientSession session,AlarmKey.Resource original) {
        return nodes.load(session,new AlertNodeLifecycleStore.Key(host.scope(),original.id(),original.incarnation()))
                .filter(row->nodes.currentRegistration(session,row.registration()))
                .filter(row->row.phase()==AlertNodeLifecycleStore.Phase.RETIRING).isPresent();
    }
    private void requireEngineSuccessor(ClientSession session,NodeEvidence evidence) {
        nodeResource(session,evidence.resource(),evidence);
        var original=nodes.load(session,new AlertNodeLifecycleStore.Key(host.scope(),evidence.nodeId(),evidence.bootId()))
                .orElseThrow(()->stale("missing-original-node"));
        if(original.phase()!=AlertNodeLifecycleStore.Phase.EXPECTED || evidence.supersedingBootId()==null)
            throw stale("engine-predecessor");
        var successor=nodes.load(session,new AlertNodeLifecycleStore.Key(host.scope(),evidence.nodeId(),evidence.supersedingBootId()))
                .orElseThrow(()->stale("missing-successor-node"));
        if(successor.phase()!=AlertNodeLifecycleStore.Phase.EXPECTED || !nodes.currentRegistration(session,successor.registration())
                || !original.registration().setup().equals(successor.registration().setup())
                || !original.registration().cache().equals(successor.registration().cache())
                || successor.registration().session().claimGeneration()<=original.registration().session().claimGeneration()
                || nodes.successor(session,successor).isPresent())throw stale("engine-successor-not-current");
        evidence.requireCurrent().run();
    }
    private void nodeResource(ClientSession session,AlarmKey.Resource resource,NodeEvidence evidence) {
        nodeResource(session,resource,evidence,false);
    }
    private void nodeResource(ClientSession session,AlarmKey.Resource resource,NodeEvidence evidence,boolean originalEngineStop) {
        evidence.requireCurrent().run();
        var row=nodes.load(session,new AlertNodeLifecycleStore.Key(host.scope(),resource.id(),resource.incarnation()))
                .orElseThrow(()->stale("missing-node-lifecycle"));
        var registration=row.registration();
        if(evidence.lifecycleRevision()!=row.revision() || !evidence.producerIncarnation().equals(registration.producerIncarnation())
                || !nodes.currentRegistration(session,registration))throw stale("node-lifecycle-binding");
        if(evidence.expected()) {
            if(originalEngineStop) {
                if(row.phase()!=AlertNodeLifecycleStore.Phase.EXPECTED)throw stale("retired-engine-boot");
            }else if(nodes.successor(session,row).isPresent())throw stale("superseded-node");
        }else if(row.phase()!=AlertNodeLifecycleStore.Phase.RETIRING) {
            if(evidence.supersedingBootId()==null)throw stale("unproven-node-retirement");
            var successor=nodes.load(session,new AlertNodeLifecycleStore.Key(host.scope(),resource.id(),evidence.supersedingBootId()))
                    .orElseThrow(()->stale("missing-successor-node"));
            if(!successor.registration().setup().equals(registration.setup()) || !successor.registration().cache().equals(registration.cache())
                    || successor.registration().session().claimGeneration()<=registration.session().claimGeneration())throw stale("unproven-successor-node");
        }
        evidence.requireCurrent().run();
    }
    @Override public PrivateMaterial resolvePermittedMaterial(AlertIntent.Identity id,DeliveryAttempt.Permit permit,Access access) {
        var value=tx(access,true,false,s->{var stored=notifications.requiredIntent(s,id,1);var v=stored.value();
            if(!clock.instant().isBefore(v.frozen().deadline())||!clock.instant().isBefore(permit.deadline())||!v.state().owner().owns(permit,clock.instant())
                    ||v.state().attempts().stream().noneMatch(a->a.permit().equals(permit)&&a.endedAt()==null))throw stale("original-permit");
            validateIntent(s,v.frozen(),true,access);return v;});
        var cipher=keys.refresh(new MongoReadBudget(Duration.ofSeconds(5)));
        materialTime(value,permit,access);
        if(value.frozen().target() instanceof AlertIntent.CandidateTarget c){try(var secret=MongoAlertCandidateSecrets.resolve(((AlertIntent.Test)id).command(),c,value.state().candidate(),cipher)){materialTime(value,permit,access);return copy(secret);}}
        if(value.frozen().target() instanceof AlertIntent.ReceiverTarget r){var capture=tx(access,true,false,s->{validateIntent(s,value.frozen(),true,access);return definitions.captureReceiver(s,r.identity());});materialTime(value,permit,access);try(var secret=MongoAlertReceiverSecrets.resolve(capture.receiver(),capture.privateSlot(),cipher)){materialTime(value,permit,access);return copy(secret);}}
        return new PrivateMaterial(null,null,null);
    }
    private void materialTime(AlertIntent.Record value,DeliveryAttempt.Permit permit,Access access){
        host.locallyActive().run();if(access!=null)access.locallyActive().run();
        if(!clock.instant().isBefore(value.frozen().deadline())||!clock.instant().isBefore(permit.deadline())||!value.state().owner().owns(permit,clock.instant()))throw stale("material-permit-cutoff");
    }
    private void requireNotificationEligibility(ClientSession s,AlertIntent.Frozen value){
        var success = value.validationSuccess();
        for(var definition:definitionSnapshot(s,Kind.SILENCE)){
            var silence=(Silence)definition;
            if (success != null && value.route() instanceof AlertIntent.ConfiguredRoute
                    && success.silencedBy(value.identity().scope(), silence, clock.instant()))
                throw stale("notification-silenced");
            for(var member:value.members())if(silence.matches(member.evaluation().key(),clock.instant()))throw stale("notification-silenced");
        }
        if(value.route() instanceof AlertIntent.ConfiguredRoute r){var subscription=(Subscription)definitions.load(s,Kind.SUBSCRIPTION,r.identity().id()).orElseThrow(()->stale("subscription")).definition();
            if(value.validationSuccess()!=null){
                if(!value.validationSuccess().matches(subscription))throw stale("subscription-no-longer-matches");
                var receiver=(AlertIntent.ReceiverTarget)value.target();
                if(subscription.channels().stream().noneMatch(channel->channel.channelType().equals(value.channel().typeId())
                        &&channel.receivers().contains(receiver.identity())))throw stale("subscription-receiver");
                return;
            }
            for(var member:value.members()){
                var episode=states.episodeEnvelope(s,member.evaluation().key(),member.episode());
                AlarmSeverity severity=episode.isEmpty()?AlarmSeverity.INDETERMINATE:episode.get().value().severity();
                if(!subscription.matches(member.evaluation().key(),severity))throw stale("subscription-no-longer-matches");
            }
            if(!subscription.inhibition().isEmpty()){
                var active=new MongoAlertReads(db,host.scope(),states,clock).activeSnapshot(s,1000);
                var policy=new AlertInhibitionPolicy(host.scope(),subscription.inhibition());
                for(var member:value.members()){
                    var dependent=states.loadEnvelope(s,member.evaluation().key()).orElseThrow(()->stale("dependent-state")).value().snapshot();
                    for(var root:active)if(policy.suppresses(root.snapshot(),dependent,dependency(s,root.snapshot().rule().key(),dependent.rule().key())))throw stale("notification-inhibited");
                }
            }
        }
    }
    private List<Definition> definitionSnapshot(ClientSession s,Kind kind){
        return definitionSnapshot(s,kind,null);
    }
    private List<Definition> definitionSnapshot(ClientSession s,Kind kind,Map<String,RuleCapability> unavailable){
        var values=new ArrayList<Definition>();String cursor=null;
        do{var page=new MongoAlertReads(db,host.scope(),states,clock).definitions(s,kind,cursor,100);values.addAll(page.rows());cursor=page.nextId();
            if(!page.unavailableRules().isEmpty()){if(unavailable==null)throw unreadable("unsupported-rule-format");unavailable.putAll(page.unavailableRules());}
            if(unavailable!=null&&kind==Kind.RULE)for(var definition:page.rows())ruleCapability((Rule)definition).ifPresent(issue->unavailable.put(issue.ruleId(),issue));
            if(values.size()>1000||values.size()==1000&&cursor!=null||unavailable!=null&&unavailable.size()>1000)throw unreadable("policy-read-budget");}while(cursor!=null);return List.copyOf(values);
    }
    private boolean dependency(ClientSession s,AlarmKey root,AlarmKey dependent){return dependency(s,root,dependent,true);}
    private boolean dependency(ClientSession s,AlarmKey root,AlarmKey dependent,boolean fence){
        if(root.resource().equals(dependent.resource()))return true;
        if(root.resource().kind().equals("source")&&dependent.resource().kind().equals("pipeline")){
            var resource=artifacts.getInTransaction(s,dependent.resource().id());
            if(resource.isPresent()&&resource.get() instanceof io.tapstate.core.model.PipelineResource pipeline&&pipeline.sourceIds().contains(root.resource().id())){
                resource(s,root.resource(),0,fence);resource(s,dependent.resource(),0,false);return true;
            }
        }
        return false;
    }
    @Override public EndedPage ended(EpisodeCursor after,int limit,ReadAccess access,AlertSnapshot.EndReason reason){access.requireActive().run();var result=tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).ended(s,after,limit,access,reason));access.requireActive().run();return result;}
    @Override public DeliveryPage deliveries(String after,int limit, String channel,DeliveryEvidence.Outcome outcome,ReadAccess access){access.requireActive().run();var result=tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).deliveries(s,after,limit,channel,outcome,access));access.requireActive().run();return result;}
    @Override public Optional<Stored<AlertIntent.Record>> delivery(String id,ReadAccess access){access.requireActive().run();var result=tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).delivery(s,id,access));access.requireActive().run();return result;}
    @Override public ActivePage active(ActiveCursor after,int limit,ReadAccess access){access.requireActive().run();return tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).active(s,after,limit,access));}
    @Override public ActivePage activeFiltered(ActiveCursor after,int limit,ReadAccess access,AlarmFilter filter){access.requireActive().run();return tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).active(s,after,limit,access,filter));}
    @Override public HistoryPage history(AlarmKey key,Long after,int limit,ReadAccess access){visible(key,access);var result=tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).history(s,key,after,limit));access.requireActive().run();return result;}
    @Override public TransitionPage transitions(AlarmKey key,TransitionCursor after,int limit,ReadAccess access){visible(key,access);var result=tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).transitions(s,key,after,limit));access.requireActive().run();return result;}
    @Override public DuePage dueIntents(Instant through,DueCursor after,int limit){return tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).due(s,through,after,limit));}
    @Override public SchedulePage dueSchedules(Instant through,ScheduleCursor after,int limit){return tx(null,false,false,s->new MongoAlertReads(db,host.scope(),states,clock).schedules(s,through,after,limit));}
    private void visible(AlarmKey key,ReadAccess access){scope(key.scope());access.requireActive().run();if(!access.permits(key))throw stale("resource-visibility");}
    private void scope(AlarmKey.Scope scope){if(!host.scope().equals(scope))throw stale("scope");}
    private static ReceiverSecretMaterial retainedMaterial(MongoAlertConfigurationStore.ReceiverCapture captured,AlertReceiver.Transport transport,
            PrivateMaterial replacement,Set<PrivateField> retain,SourceConfigCipher cipher){
        if(captured==null)throw stale("candidate-original-receiver");
        try(var original=MongoAlertReceiverSecrets.resolve(captured.receiver(),captured.privateSlot(),cipher)){
            byte[] a=replacement==null?null:replacement.authentication(),c=replacement==null?null:replacement.privateCa();
            try{
                if(retain.contains(PrivateField.AUTHENTICATION)){
                    if(a!=null||!AlertReceiver.authenticationIdentity(captured.receiver().transport()).equals(AlertReceiver.authenticationIdentity(transport)))throw stale("retained-authentication-binding");
                    a=original.authentication();
                }
                if(retain.contains(PrivateField.PRIVATE_CA)){
                    if(c!=null||captured.receiver().transport().trust()!=AlertReceiver.Trust.PRIVATE_CA||transport.trust()!=AlertReceiver.Trust.PRIVATE_CA)throw stale("retained-trust-binding");c=original.privateCa();
                }
                if(retain.contains(PrivateField.ENDPOINT) && (replacement!=null&&replacement.endpoint()!=null
                        || transport instanceof AlertReceiver.Email || original.webhookEndpoint()==null
                        || !AlertReceiver.https(transport).matchesEndpoint(original.webhookEndpoint()))) throw stale("retained-endpoint-binding");
                var endpoint=replacement!=null&&replacement.endpoint()!=null?replacement.endpoint():original.webhookEndpoint();
                return new ReceiverSecretMaterial(a,c,endpoint);
            }finally{if(a!=null)Arrays.fill(a,(byte)0);if(c!=null)Arrays.fill(c,(byte)0);}
        }
    }
    private static ReceiverSecretMaterial material(PrivateMaterial value){if(value==null)return null;byte[] a=value.authentication(),c=value.privateCa();try{return new ReceiverSecretMaterial(a,c,value.endpoint());}finally{if(a!=null)Arrays.fill(a,(byte)0);if(c!=null)Arrays.fill(c,(byte)0);}}
    private static PrivateMaterial copy(ReceiverSecretMaterial value){byte[] a=value.authentication(),c=value.privateCa();try{return new PrivateMaterial(a,c,value.webhookEndpoint());}finally{if(a!=null)Arrays.fill(a,(byte)0);if(c!=null)Arrays.fill(c,(byte)0);}}
    private static Outcome outcome(Enum<?> value){if(value.name().equals("CONFLICT"))throw new Conflict();return Outcome.valueOf(value.name());}
    private static final class Conflict extends RuntimeException { }
    private static TapstateException stale(String action){return new TapstateException(AlertError.STALE_ACTION,Map.of("action",action),null);}
    private static TapstateException unreadable(String field){return new TapstateException(IoError.DOCUMENT_UNREADABLE,Map.of("id","alert-store","field",field),null);}
    private void definitionCapacity(ClientSession session,Definition value) {
        var collection=switch(value.header().identity().kind()){case RULE->SystemCollections.ALERT_RULES;case RECEIVER->SystemCollections.ALERT_RECEIVERS;case SUBSCRIPTION->SystemCollections.ALERT_SUBSCRIPTIONS;case SILENCE->SystemCollections.ALERT_SILENCES;};
        if(!hasDefinitionCapacity(session,collection))throw new TapstateException(AlertError.INVALID_CONFIGURATION,Map.of("field",collection.collectionName(),"reason","definition-capacity"),null);
        admission(collection.collectionName(),1);
    }
    private boolean hasDefinitionCapacity(ClientSession session, SystemCollections collection) {
        var scope = new Document("_id.authorityId", host.scope().authorityId()).append("_id.clusterId", host.scope().clusterId());
        return collection.on(db).countDocuments(session, scope, new com.mongodb.client.model.CountOptions().limit(MAX_DEFINITIONS))
                < MAX_DEFINITIONS;
    }
    private boolean maintenanceMutation(ClientSession session,SystemCollections c,Document original,Document replacement) {
        if(MongoAlertConfigurationStore.COLLECTIONS.contains(c))return replacement==null?definitions.removeForMaintenance(session,c,original):definitions.replaceForMaintenance(session,c,original,replacement);
        if(MongoAlertStateStore.COLLECTIONS.contains(c))return replacement==null?states.removeForMaintenance(session,c,original):states.replaceForMaintenance(session,c,original,replacement);
        if(MongoAlertNotificationStore.COLLECTIONS.contains(c))return replacement==null?notifications.removeForMaintenance(session,c,original):notifications.replaceForMaintenance(session,c,original,replacement);
        if(c==SystemCollections.ALERT_NODE_LIFECYCLES && replacement==null)return nodes.removeForMaintenance(session,original);
        throw new IllegalArgumentException("foreign maintenance resource");
    }

}
