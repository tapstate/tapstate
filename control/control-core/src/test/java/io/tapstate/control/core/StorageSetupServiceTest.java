package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class StorageSetupServiceTest {
    static final StorageSetupScope SCOPE = new StorageSetupScope("cluster", "installation", "operation", 1);
    private static StorageBinding.Connection connection(String database) {
        return new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                "mongodb://user:sentinel-secret@host/" + database, database, null);
    }
    static final StorageSetupService.Candidate CANDIDATE = new StorageSetupService.Candidate(
            connection("config"), connection("cache"), connection("master"));
    static final class Time extends Clock {
        Instant now = Instant.parse("2026-10-20T00:00:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId ignored) { return this; }
        @Override public Instant instant() { return now; }
    }
    static final class States implements StorageSetupStateStore {
        Status state = new Status(SCOPE, Phase.CONFIG_PREPARED, 0);
        Binding store;
        @Override public StorageSetupStateStore guardedBy(Runnable active) { active.run(); return this; }
        @Override public Status load() { return state; }
        @Override public View loadView() {
            return new View(state, Optional.ofNullable(store.binding), store.cachePreparation());
        }
        @Override public View requireCurrentView(StorageSetupScope expected, Purpose purpose) {
            requireCurrent(expected, purpose); return loadView();
        }
        @Override public Status rotate(StorageSetupScope expected, Purpose purpose) { throw new UnsupportedOperationException(); }
        @Override public void requireCurrent(StorageSetupScope expected, Purpose purpose) {
            if (!state.scope().equals(expected) || state.phase() == Phase.COMPLETE) throw new TapstateException(ControlError.BOOTSTRAP_FORBIDDEN, Map.of(), null);
        }
    }
    static final class Binding implements StorageBindingStore {
        final States states;
        final Binding root;
        final Runnable active;
        StorageBinding binding;
        int inserts;
        Runnable beforeCommit = () -> {};
        Binding(States states) { this.states = states; this.root = this; this.active = () -> {}; states.store = this; }
        Binding(Binding root, Runnable active) { this.states = root.states; this.root = root; this.active = active; }
        @Override public StorageBindingStore guardedBy(Runnable guard) { return new Binding(root, guard); }
        @Override public Optional<StorageBinding> load() { active.run(); return Optional.ofNullable(root.binding); }
        @Override public Optional<CachePreparation> cachePreparation() { return root.binding == null ? Optional.empty() : Optional.of(preparation()); }
        private CachePreparation preparation() { return new CachePreparation(SCOPE.operationId(), new CacheAuthScope(SCOPE.clusterId(), 1, StorageBinding.Mode.OP, "incarnation", 1)); }
        @Override public StorageBinding commit(StorageSetupScope expected, StorageBinding.Mode mode, StorageBinding.Connection cache, SourceResource source) {
            return commitWithFirstCache(expected, mode, cache, source).binding();
        }
        @Override public StorageBindingCommit commitWithFirstCache(StorageSetupScope expected, StorageBinding.Mode mode,
                StorageBinding.Connection cache, SourceResource source) {
            return commitWithFirstCache(expected, mode, cache, source, () -> {});
        }
        @Override public StorageBindingCommit commitWithFirstCache(StorageSetupScope expected, StorageBinding.Mode mode,
                StorageBinding.Connection cache, SourceResource source, Runnable requireCommit) {
            active.run(); requireCommit.run(); root.beforeCommit.run(); requireCommit.run(); active.run();
            boolean first = root.binding == null;
            if (first) {
                root.inserts++;
                root.binding = new StorageBinding(expected, mode, 1, source.id(), cache);
                states.state = new StorageSetupStateStore.Status(expected, StorageSetupStateStore.Phase.STORAGE_BOUND, 1);
            }
            return new StorageBindingCommit(root.binding, preparation(), first ? Optional.of(new FirstCacheCreation() {
                @Override public CachePreparation preparation() { return Binding.this.preparation(); }
                @Override public void consume() { active.run(); }
                @Override public void requireActive() { active.run(); }
            }) : Optional.empty());
        }
        @Override public StorageBinding complete(StorageSetupScope expected) { throw new UnsupportedOperationException(); }
    }
    static final class Target implements StorageSetupService.DefaultTarget {
        StorageSetupService.ConnectorIdentity identity = new StorageSetupService.ConnectorIdentity("a".repeat(64), "b".repeat(64));
        int tests;
        @Override public StorageSetupService.ConnectorIdentity identity(StorageBinding.Connection master) { return identity; }
        @Override public SourceResource definition(StorageBinding.Connection master, String id) {
            return new SourceResource(id, null, master.kind() == StorageBinding.Connection.Kind.ATLAS ? "mongodb-atlas" : "mongodb", Map.of("isUri", true, "uri", master.uri()), null, null, null, null);
        }
        @Override public void test(StorageBinding.Connection master, SourceResource source, StorageSetupService.ConnectorIdentity original) { tests++; }
    }
    static final class Fixture {
        final Time time = new Time(); final States states = new States(); final Binding binding = new Binding(states); final Target target = new Target();
        final List<AuditRecord> audit = new ArrayList<>();
        Runnable onAudit = () -> {};
        java.util.function.Consumer<StorageBindingCommit> continuation = committed -> {};
        StorageInitializationProgress progress;
        boolean operationAlive = true;
        StorageBinding.Mode mode = StorageBinding.Mode.OP;
        StorageBinding.Connection installedConfiguration = CANDIDATE.configuration();
        StorageConnectionProbe probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {}
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        StorageSetupService service() {
            return new StorageSetupService(mode, binding, states, probe, target, () -> Optional.ofNullable(installedConfiguration),
                    new AuditGate(record -> { onAudit.run(); audit.add(record); }, time), time, () -> {
                        if (!operationAlive) throw new TapstateException(ControlError.STORAGE_UNAVAILABLE, Map.of(), null);
                    }, continuation, java.util.function.Supplier::get, (scope, tested, active) -> {}, progress);
        }
        Map<StorageSetupService.Layer,String> tested(StorageSetupService service, StorageSetupService.Candidate candidate) {
            var stamps = new EnumMap<StorageSetupService.Layer,String>(StorageSetupService.Layer.class);
            stamps.put(StorageSetupService.Layer.CACHE, service.test(SCOPE, () -> {}, candidate, StorageSetupService.Layer.CACHE).testStamp());
            return stamps;
        }
    }
    @Test void cacheProofCommitsWithoutAnyMasterProbe() {
        var f = new Fixture(); var probes = new ArrayList<String>();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {
                probes.add(input.database());
                if (input.database().equals("master")) throw new AssertionError("MASTER must not be contacted");
            }
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        var service = f.service();
        var stamp = service.test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE).testStamp();
        assertThat(service.commit("owner", SCOPE, () -> {}, CANDIDATE,
                Map.of(StorageSetupService.Layer.CACHE, stamp)).bindingVersion()).isEqualTo(1);
        assertThat(probes).contains("config", "cache").doesNotContain("master");
        assertThat(f.target.tests).isZero();
    }

    @Test void cacheTestReportsTheEmptinessCheck() {
        var result = new Fixture().service().test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE);
        assertThat(result.checks()).contains("cache-database-empty", "transactional-crud", "index-permissions");
    }

    @Test void retestingTheBoundCacheDoesNotRequireItToBeEmpty() {
        var f = new Fixture(); var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        service.commit("owner", SCOPE, () -> {}, CANDIDATE, stamps);
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {}
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { return CacheTestResult.occupied(null); }
        };
        var result = f.service().test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE);
        assertThat(result.checks()).containsExactly("transactional-crud", "index-permissions");
        var different = new StorageSetupService.Candidate(CANDIDATE.configuration(), connection("other"), CANDIDATE.master());
        var retestService = f.service();
        assertThatThrownBy(() -> retestService.test(SCOPE, () -> {}, different, StorageSetupService.Layer.CACHE))
                .isInstanceOf(TapstateException.class);
    }

    @Test void opLocalSetupPreservesLayerAndCauseWhenRecheckFails() {
        var f = new Fixture();
        f.states.state = new StorageSetupStateStore.Status(SCOPE, StorageSetupStateStore.Phase.LOCAL_SETUP, 0);
        var refused = new java.util.concurrent.atomic.AtomicBoolean();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {
                if (refused.get()) throw new TapstateException(IoError.STORE_UNAUTHORIZED, Map.of(), null);
            }
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        var service = f.service(); var stamps = f.tested(service, CANDIDATE); refused.set(true);
        assertThatThrownBy(() -> service.commit("owner", SCOPE, () -> {}, CANDIDATE, stamps))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ControlError.STORAGE_TEST_FAILED);
                    assertThat(failure.args()).containsEntry("layer", "CONFIG").containsEntry("causeCode", IoError.STORE_UNAUTHORIZED.code());
                });
    }

    @Test void anUnsupportedOccupancyProbeCannotClaimAnEmptyDatabase() {
        StorageConnectionProbe probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {}
        };
        assertThatThrownBy(() -> probe.testCache(CANDIDATE.cache()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED));
    }

    @Test void occupiedCacheCandidateDoesNotReceiveATestStamp() {
        var f = new Fixture();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {}
            @Override public CacheTestResult testCache(StorageBinding.Connection input) {
                return CacheTestResult.occupied("cache_483921");
            }
        };
        assertThatThrownBy(() -> f.service().test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ControlError.STORAGE_CACHE_DATABASE_OCCUPIED_SUGGESTED);
                    assertThat(failure.args()).containsEntry("database", "cache")
                            .containsEntry("suggestedDatabase", "cache_483921");
                });
    }

    @Test void occupiedCacheWithoutAVerifiedSuggestionStillUsesAnActionableCode() {
        var f = new Fixture();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {}
            @Override public CacheTestResult testCache(StorageBinding.Connection input) {
                return CacheTestResult.occupied(null);
            }
        };
        assertThatThrownBy(() -> f.service().test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ControlError.STORAGE_CACHE_DATABASE_OCCUPIED);
                    assertThat(failure.args()).containsEntry("database", "cache")
                            .doesNotContainKey("suggestedDatabase");
                });
    }

    @Test void commitRechecksCacheEmptinessBeforeWritingTheBinding() {
        var f = new Fixture();
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {}
            @Override public CacheTestResult testCache(StorageBinding.Connection input) {
                return checks.getAndIncrement() == 0
                        ? CacheTestResult.emptyDatabase()
                        : CacheTestResult.occupied("cache_483921");
            }
        };
        var service = f.service();
        var stamp = service.test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE).testStamp();
        assertThatThrownBy(() -> service.commit("owner", SCOPE, () -> {}, CANDIDATE,
                Map.of(StorageSetupService.Layer.CACHE, stamp)))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ControlError.STORAGE_CACHE_DATABASE_OCCUPIED_SUGGESTED);
                    assertThat(failure.args()).containsEntry("database", "cache")
                            .containsEntry("suggestedDatabase", "cache_483921");
                });
        assertThat(f.binding.inserts).isZero();
    }

    @Test void failedRetestRevokesThePreviousProofForTheSameCandidate() {
        var fixture = new Fixture();
        var refusing = new java.util.concurrent.atomic.AtomicBoolean();
        fixture.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {}
            @Override public CacheTestResult testCache(StorageBinding.Connection input) {
                return refusing.get() ? CacheTestResult.occupied(null) : CacheTestResult.emptyDatabase();
            }
        };
        var service = fixture.service();
        var original = fixture.tested(service, CANDIDATE);
        refusing.set(true);
        assertThatThrownBy(() -> service.test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_CACHE_DATABASE_OCCUPIED));
        refusing.set(false);
        assertThatThrownBy(() -> service.commit("owner", SCOPE, () -> {}, CANDIDATE, original))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.STORAGE_TEST_REQUIRED));
    }

    @Test void aCacheProofDoesNotDependOnTheUncontactedMasterCandidate() {
        var f = new Fixture(); var service = f.service();
        var stamp = service.test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE).testStamp();
        var changed = new StorageSetupService.Candidate(CANDIDATE.configuration(), CANDIDATE.cache(), connection("other_master"));
        assertThat(service.commit("owner", SCOPE, () -> {}, changed,
                Map.of(StorageSetupService.Layer.CACHE, stamp)).bindingVersion()).isEqualTo(1);
        assertThat(f.target.tests).isZero();
    }

    @Test void cloudConfigurationIsServerOwnedAndNeverRequiredFromTheBrowser() {
        var f = new Fixture(); f.mode = StorageBinding.Mode.CLOUD;
        var service = f.service();
        var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.ATLAS, "mongodb+srv://user:secret@customer/cache?tls=true", "cache", null);
        var master = new StorageBinding.Connection(StorageBinding.Connection.Kind.ATLAS, "mongodb+srv://user:secret@customer/master?tls=true", "master", null);
        assertThatCode(() -> service.test(SCOPE, () -> {}, new StorageSetupService.Candidate(null, cache, master), StorageSetupService.Layer.CACHE))
                .doesNotThrowAnyException();
    }

    @Test void aCloudCandidateCanBindAPlainMongodbConnection() {
        var f = new Fixture(); f.mode = StorageBinding.Mode.CLOUD;
        var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://user:secret@customer/cache", "cache", null);
        var master = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://user:secret@customer/master", "master", null);
        var candidate = new StorageSetupService.Candidate(null, cache, master);
        var service = f.service();
        var stamps = f.tested(service, candidate);
        assertThat(service.commit("owner", SCOPE, () -> {}, candidate, stamps).bindingVersion()).isEqualTo(1);
        assertThat(f.binding.inserts).isEqualTo(1);
    }

    @Test void aCloudStorageKindMustFollowItsConnectionUriScheme() {
        var f = new Fixture(); f.mode = StorageBinding.Mode.CLOUD;
        var service = f.service();
        var relabelledSrv = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                "mongodb+srv://user:secret@customer/cache", "cache", null);
        var srvCandidate = new StorageSetupService.Candidate(null, relabelledSrv, connection("master"));
        assertThatThrownBy(() -> service.test(SCOPE, () -> {}, srvCandidate, StorageSetupService.Layer.CACHE))
                .isInstanceOf(TapstateException.class).hasMessageStartingWith(ControlError.MALFORMED_REQUEST.code());
        var relabelledPlain = new StorageBinding.Connection(StorageBinding.Connection.Kind.ATLAS,
                "mongodb://user:secret@customer/cache", "cache", null);
        var plainCandidate = new StorageSetupService.Candidate(null, relabelledPlain, connection("master"));
        assertThatThrownBy(() -> service.test(SCOPE, () -> {}, plainCandidate, StorageSetupService.Layer.CACHE))
                .isInstanceOf(TapstateException.class).hasMessageStartingWith(ControlError.MALFORMED_REQUEST.code());
    }

    @Test void savingRetainsOnlyTheCurrentCandidatesVerifiedChecksWhileRecheckingConnections() {
        var f = new Fixture(); f.progress = new StorageInitializationProgress(f.time);
        var committing = new java.util.concurrent.atomic.AtomicBoolean();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {
                if (committing.get()) {
                    var view = f.progress.snapshot(SCOPE).orElseThrow();
                    assertThat(view.connectionChecks()).containsEntry(StorageSetupService.Layer.CACHE, f.time.instant());
                    assertThat(view.connectionChecks().values()).allMatch(f.time.instant()::equals);
                }
            }
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        var service = f.service();
        var stamps = f.tested(service, CANDIDATE);
        f.binding.beforeCommit = () -> { throw new TapstateException(ControlError.STORAGE_UNAVAILABLE, Map.of(), null); };
        committing.set(true);
        assertThatThrownBy(() -> service.commit("owner", SCOPE, () -> {}, CANDIDATE, stamps)).isInstanceOf(TapstateException.class);
        committing.set(false);
        f.time.now = f.time.now.plusSeconds(60);
        var changed = new StorageSetupService.Candidate(CANDIDATE.configuration(), connection("cache-next"), connection("master-next"));
        var changedStamps = f.tested(service, changed);
        f.binding.beforeCommit = () -> {};
        committing.set(true);
        service.commit("owner", SCOPE, () -> {}, changed, changedStamps);
        assertThat(f.binding.inserts).isEqualTo(1);
    }
    @Test void anOpCandidateCanBeTestedBeforeItsConfigurationUriIsInstalled() {
        var f = new Fixture(); f.installedConfiguration = null;
        var service = f.service();
        assertThatCode(() -> service.test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE)).doesNotThrowAnyException();
    }
    @Test void cloudCannotReplaceItsPlatformConfiguration() {
        var f = new Fixture(); f.mode = StorageBinding.Mode.CLOUD;
        assertThatThrownBy(() -> f.service().test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE))
                .isInstanceOf(TapstateException.class).hasMessage(ControlError.STORAGE_SCOPE_CONFLICT.code());
    }
    @Test void opCommitWaitsForTheOriginalConfigurationHandoff() {
        var f = new Fixture(); f.installedConfiguration = null;
        var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        assertThatThrownBy(() -> service.commit("owner", SCOPE, () -> {}, CANDIDATE, stamps))
                .isInstanceOf(TapstateException.class).hasMessage(ControlError.STORAGE_UNAVAILABLE.code());
        assertThat(f.binding.inserts).isZero(); assertThat(f.audit).isEmpty();
        f.installedConfiguration = CANDIDATE.configuration();
        assertThat(service.commit("owner", SCOPE, () -> {}, CANDIDATE, stamps).bindingVersion()).isEqualTo(1);
    }
    @Test void formalLayerTestsPublishOneBindingAndAnExpiredRetryOnlyReadsTheOriginalResult() {
        var f = new Fixture(); var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        assertThat(f.target.tests).isZero();
        assertThat(service.commit("admin", SCOPE, () -> {}, CANDIDATE, stamps).setupPhase()).isEqualTo(StorageSetupStateStore.Phase.STORAGE_BOUND);
        f.time.now = f.time.now.plus(Duration.ofDays(1));
        assertThat(service.commit("admin", SCOPE, () -> {}, CANDIDATE, Map.of()).bindingVersion()).isEqualTo(1);
        assertThat(f.binding.inserts).isEqualTo(1);
        assertThat(f.audit).allSatisfy(record -> assertThat(record.operationId()).isEqualTo("storage.setup.commit"));
    }
    @Test void aCommittedFirstCacheInvocationIsIndependentFromExpiringSubmissionStamps() {
        var f = new Fixture(); var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        service.commit("admin", SCOPE, () -> {}, CANDIDATE, stamps);
        var retained = service.pending(SCOPE, () -> {}).orElseThrow().firstCreation().orElseThrow();
        f.time.now = f.time.now.plus(StorageSetupService.TEST_LIFETIME);
        assertThatCode(retained::requireActive).doesNotThrowAnyException();
        f.operationAlive = false;
        assertThatThrownBy(retained::requireActive).isInstanceOf(TapstateException.class);
    }
    @Test void aLostRequestDoesNotDiscardTheCommittedOperationOrItsOriginalFirstCreation() {
        var f = new Fixture(); var allowed = new java.util.concurrent.atomic.AtomicBoolean(true);
        Runnable request = () -> { if (!allowed.get()) throw new TapstateException(ControlError.UNAUTHENTICATED, Map.of(), null); };
        var seen = new ArrayList<StorageBindingCommit>();
        f.continuation = committed -> {
            seen.add(committed); allowed.set(false);
            throw new TapstateException(ControlError.STORAGE_UNAVAILABLE, Map.of(), null);
        };
        var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        assertThatThrownBy(() -> service.commit("admin", SCOPE, request, CANDIDATE, stamps)).isInstanceOf(TapstateException.class);
        assertThat(service.pending(SCOPE, () -> {}).orElseThrow()).isSameAs(seen.getFirst());
        allowed.set(true); f.time.now = f.time.now.plus(Duration.ofDays(1));
        assertThatThrownBy(() -> service.commit("admin", SCOPE, request, CANDIDATE, Map.of())).isInstanceOf(TapstateException.class);
        assertThat(seen).hasSize(2); assertThat(seen.getLast()).isSameAs(seen.getFirst());
        assertThat(f.binding.inserts).isOne();
    }
    @Test void auditFailureNeverCallsContinuation() {
        var f = new Fixture(); var continuations = new java.util.concurrent.atomic.AtomicInteger();
        f.continuation = committed -> continuations.incrementAndGet();
        f.onAudit = () -> { throw new IllegalStateException("audit unavailable"); };
        var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        assertThatThrownBy(() -> service.commit("admin", SCOPE, () -> {}, CANDIDATE, stamps)).isInstanceOf(TapstateException.class);
        assertThat(continuations).hasValue(0); assertThat(f.binding.inserts).isZero();
    }
    @Test void changedMembershipCannotProveThatEqualDatabaseNamesAreIsolated() {
        var f = new Fixture(); var counter = new java.util.concurrent.atomic.AtomicInteger();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) { counter.incrementAndGet(); }
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        var service = f.service(); var shared = new StorageSetupService.Candidate(CANDIDATE.configuration(), CANDIDATE.configuration(), CANDIDATE.master());
        assertThatThrownBy(() -> {
            var stamps = f.tested(service, shared);
            service.commit("admin", SCOPE, () -> {}, shared, stamps);
        }).isInstanceOf(TapstateException.class);
        assertThat(f.binding.inserts).isZero();
    }
    @Test void revokedDatabasePermissionsAreCheckedAgainBeforeBindingPublication() {
        var f = new Fixture(); var allowed = new java.util.concurrent.atomic.AtomicBoolean(true);
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {
                if (!allowed.get()) throw new TapstateException(ControlError.UNREACHABLE, Map.of(), null);
            }
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        var service = f.service(); var stamps = f.tested(service, CANDIDATE); allowed.set(false);
        assertThatThrownBy(() -> service.commit("admin", SCOPE, () -> {}, CANDIDATE, stamps)).isInstanceOf(TapstateException.class);
        assertThat(f.binding.inserts).isZero(); assertThat(f.audit).isEmpty();
    }
    @Test void changingAnyConnectionInvalidatesAllLayerProofs() {
        var f = new Fixture(); var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        var changed = new StorageSetupService.Candidate(CANDIDATE.configuration(),
                new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://other:another-secret@host/cache", "cache", null), CANDIDATE.master());
        assertThatThrownBy(() -> service.commit("admin", SCOPE, () -> {}, changed, stamps)).isInstanceOf(TapstateException.class);
        assertThat(f.binding.inserts).isZero(); assertThat(f.audit).isEmpty();
    }
    @Test void aCacheProofDoesNotBindTheUntestedConnectorArtifact() {
        var f = new Fixture(); var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        f.target.identity = new StorageSetupService.ConnectorIdentity("c".repeat(64), "b".repeat(64));
        assertThat(service.commit("admin", SCOPE, () -> {}, CANDIDATE, stamps).bindingVersion()).isEqualTo(1);
        assertThat(f.binding.inserts).isOne();
    }
    @Test void anAuditDelayCannotTurnAnExpiredStampIntoAnAuthorizedWrite() {
        var f = new Fixture(); var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        f.onAudit = () -> f.time.now = f.time.now.plus(StorageSetupService.TEST_LIFETIME);
        assertThatThrownBy(() -> service.commit("admin", SCOPE, () -> {}, CANDIDATE, stamps)).isInstanceOf(TapstateException.class);
        assertThat(f.binding.inserts).isZero(); assertThat(f.audit).hasSize(1);
    }
    @Test void theStoreCallbackRechecksTheStampAfterAnInitialAuthorization() {
        var f = new Fixture(); var service = f.service(); var stamps = f.tested(service, CANDIDATE);
        f.binding.beforeCommit = () -> f.time.now = f.time.now.plus(StorageSetupService.TEST_LIFETIME);
        assertThatThrownBy(() -> service.commit("admin", SCOPE, () -> {}, CANDIDATE, stamps)).isInstanceOf(TapstateException.class);
        assertThat(f.binding.inserts).isZero();
    }
    @Test void missingLayerTestAndAnUntrustedConfigurationTargetCannotPublish() {
        var f = new Fixture(); var service = f.service();
        assertThatThrownBy(() -> service.commit("admin", SCOPE, () -> {}, CANDIDATE, Map.of())).isInstanceOf(TapstateException.class);
        var other = new StorageSetupService.Candidate(connection("other_config"), CANDIDATE.cache(), CANDIDATE.master());
        var otherStamp = service.test(SCOPE, () -> {}, other, StorageSetupService.Layer.CACHE).testStamp();
        assertThatThrownBy(() -> service.commit("owner", SCOPE, () -> {}, other,
                Map.of(StorageSetupService.Layer.CACHE, otherStamp))).isInstanceOf(TapstateException.class);
        assertThat(f.binding.inserts).isZero();
    }
    @Test void aProbeRefusalCarriesOnlyItsLayerAndCanonicalCode() {
        var f = new Fixture();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {
                throw new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", "sentinel-secret"), null);
            }
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        assertThatThrownBy(() -> f.service().test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE))
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(ControlError.STORAGE_TEST_FAILED);
                    assertThat(refused.args().toString()).doesNotContain("sentinel-secret"); assertThat(refused.getCause()).isNull();
                });
    }
    @Test void aLegacyProbeFailureCannotInjectItsOperationIdentityOrMessageIntoLogs() {
        var f = new Fixture();
        var unsafe = new StorageSetupScope("cluster", "installation", "unsafe\noperation-secret", 2);
        f.states.state = new StorageSetupStateStore.Status(unsafe, StorageSetupStateStore.Phase.CONFIG_PREPARED, 0);
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) { throw new TapstateException(IoError.STORE_UNAUTHORIZED, Map.of("secret", "credential-sentinel"), null); }
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        var logger = java.util.logging.Logger.getLogger(StorageSetupService.class.getName());
        var records = new ArrayList<java.util.logging.LogRecord>();
        var handler = new java.util.logging.Handler() {
            @Override public void publish(java.util.logging.LogRecord record) { records.add(record); }
            @Override public void flush() {}
            @Override public void close() {}
        };
        logger.addHandler(handler);
        try {
            assertThatThrownBy(() -> f.service().test(unsafe, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.args())
                            .containsEntry("layer", "CACHE").containsEntry("causeCode", IoError.STORE_UNAUTHORIZED.code()));
            assertThat(records).singleElement().satisfies(record -> assertThat(record.getMessage())
                    .contains("operationId=unavailable", "generation=2", "layer=CACHE", "step=UNAVAILABLE")
                    .doesNotContain("operation-secret", "credential-sentinel"));
        } finally { logger.removeHandler(handler); }
    }

    @Test void aTypedProbeFailureLogsItsEvidenceBesideTheVerifiedOperation() {
        var f = new Fixture();
        f.probe = new StorageConnectionProbe() {
            @Override public StorageBinding.Connection normalize(StorageBinding.Connection input) { return input; }
            @Override public void test(StorageBinding.Connection input) {
                throw new StorageProbeFailure(IoError.STORE_UNAUTHORIZED, Map.of(), StorageProbeFailure.Step.CONNECT,
                        StorageProbeFailure.DriverType.SECURITY, -4, StorageProbeFailure.DriverType.COMMAND, 18);
            }
            @Override public CacheTestResult testCache(StorageBinding.Connection input) { test(input); return CacheTestResult.emptyDatabase(); }
        };
        var logger = java.util.logging.Logger.getLogger(StorageSetupService.class.getName());
        var records = new ArrayList<java.util.logging.LogRecord>();
        var handler = new java.util.logging.Handler() {
            @Override public void publish(java.util.logging.LogRecord record) { records.add(record); }
            @Override public void flush() {}
            @Override public void close() {}
        };
        logger.addHandler(handler);
        try {
            assertThatThrownBy(() -> f.service().test(SCOPE, () -> {}, CANDIDATE, StorageSetupService.Layer.CACHE))
                    .isInstanceOf(TapstateException.class);
            assertThat(records).singleElement().satisfies(record -> assertThat(record.getMessage())
                    .contains("operationId=operation", "generation=1", "layer=CACHE", "step=CONNECT", "cause_code=18"));
        } finally { logger.removeHandler(handler); }
    }

}
