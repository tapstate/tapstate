package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorNoteOrigin;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.LocalConnectorArtifacts;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineSourceConfig;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.CapturePreparation;
import io.tapstate.spi.store.CaptureStatePreparations;
import io.tapstate.spi.store.ConnectorBindingStore;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.ConnectorRunBindings.Binding;
import io.tapstate.spi.store.ConnectorRunBindings.Handoff;
import io.tapstate.spi.store.ConnectorRunBindings.Phase;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteScope;
import io.tapstate.spi.store.RequiredNoteStore;
import io.tapstate.spi.store.SrsConsumerContext;
import io.tapstate.spi.store.SrsConsumerKey;
import io.tapstate.spi.store.SrsConsumerMembership;
import io.tapstate.spi.store.SrsConsumerStore;
import io.tapstate.spi.store.SrsStoreViews;
import io.tapstate.spi.store.SrsStores;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class PipelineConnectorExecutionsTest {
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 1, "cache", "flow", 7);
    private static final PipelineIntentSnapshot START = intent(SCOPE, 2, PipelineState.RUNNING);
    private static final PipelineIntentSnapshot STOPPED = intent(SCOPE, 3, PipelineState.STOPPED);
    private static final String CONNECTOR = "mongodb";
    private static final String OLD_HASH = "a".repeat(64);
    private static final String NEW_HASH = "b".repeat(64);
    private static final String CHAIN = "mck-orders";
    private static final WorkloadClaimFence CLAIM = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "flow"),
            new WorkloadOwner("node", "boot"), 3, 2, 1);
    private static final Runnable ACTIVE = () -> {};
    private static final PipelineConnectorExecutions.Node SOURCE = new PipelineConnectorExecutions.Node(
            "input", PipelineNode.Purpose.CAPTURE, CONNECTOR, Map.of("database", "orders"), CHAIN);
    private static final PipelineConnectorExecutions.Node TARGET = new PipelineConnectorExecutions.Node(
            "target", PipelineNode.Purpose.SYNC, CONNECTOR, Map.of("database", "output"), null);

    @Test
    void upgradesPrivateNotesWhileKeepingTheOriginalSharedReader() {
        var f = new Fixture();
        var original = List.of(shared(SOURCE, CHAIN, OLD_HASH), privateBinding(TARGET, OLD_HASH));
        var requested = new Handoff(2, Phase.REQUESTED, List.of(), List.of());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, original, requested)));
        when(f.notes.origin(original.getFirst().notes())).thenReturn(origin(SOURCE, OLD_HASH));
        var newNotes = new RequiredNoteScope(RequiredNoteOwner.forArtifact(1, new PipelineNode("flow", TARGET.id()),
                TARGET.purpose(), 7, NEW_HASH, 2), 1);
        var candidate = List.of(original.getFirst(),
                new Binding(TARGET.id(), TARGET.purpose(), CONNECTOR, "2.0", NEW_HASH, newNotes, null, null));
        var pending = new Handoff(2, Phase.PREPARED, candidate, List.of());
        when(f.bindings.prepare(START, candidate)).thenReturn(state(1, original, pending));
        when(f.notes.prepareArtifactBinding(newNotes.owner(), origin(TARGET, NEW_HASH), original.getLast().notes()))
                .thenReturn(newNotes);

        f.executions.prepare(START, List.of(SOURCE, TARGET), CLAIM, ACTIVE);
        verify(f.connectors).retain(ref(NEW_HASH));
        verify(f.notes).prepareArtifactBinding(newNotes.owner(), origin(TARGET, NEW_HASH), original.getLast().notes());
        verifyNoInteractions(f.consumers);

        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, original, pending)));
        when(f.intents.load("flow")).thenReturn(Optional.of(START));
        var chosen = f.executions.selection(SCOPE, ACTIVE);
        assertThat(chosen.binding(SOURCE.id(), SOURCE.purpose())).isEqualTo(candidate.getFirst());
        assertThat(chosen.previous(TARGET.id(), TARGET.purpose())).isEqualTo(original.getLast());
        assertThat(f.executions.effective(SCOPE, ACTIVE).current()).containsExactlyElementsOf(original);

        var published = new Handoff(2, Phase.PUBLISHED, candidate, original);
        when(f.bindings.publish(START)).thenReturn(state(2, candidate, published));
        f.executions.publish(START, List.of(SOURCE, TARGET), CLAIM, ACTIVE);
        var order = inOrder(f.bindings, f.consumers);
        order.verify(f.bindings).publish(START);
        verifyNoInteractions(f.consumers);
        order.verify(f.bindings).complete(SCOPE, 2);
    }

    @Test
    void abandoningAPreparedHandoffDetachesOnlyItsCandidateAndKeepsTheEffectiveBinding() {
        var f = new Fixture();
        var effective = List.of(shared(SOURCE, CHAIN, OLD_HASH));
        var staged = List.of(shared(SOURCE, "mcv-candidate", NEW_HASH));
        var prepared = state(1, effective, new Handoff(2, Phase.PREPARED, staged, List.of()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(prepared));
        var candidate = f.member("mcv-candidate");

        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.consumers).detach(candidate.context(), candidate.revision(), CLAIM);
        verify(f.consumers, never()).find(key(CHAIN));
        verify(f.bindings).abort(SCOPE, 2);
        verify(f.bindings, never()).publish(any());
    }

    @Test
    void failedStartCanOnlyDetachItsExactUnpublishedReplacementMember() {
        var f = new Fixture();
        var candidate = f.member("srs-recovery-current");
        var other = f.member("srs-recovery-renewed");
        var renewed = new SrsConsumerMembership(other.context(), other.revision() + 1, false, other.tables(), CLAIM);
        when(f.consumers.find(other.context().key())).thenReturn(Optional.of(renewed));
        var sink = List.of(privateBinding(TARGET, OLD_HASH));
        var prepared = state(1, List.of(), new Handoff(2, Phase.PREPARED, sink, List.of()));
        var published = state(2, sink, new Handoff(2, Phase.PUBLISHED, sink, List.of()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(published), Optional.of(prepared));
        f.executions.joinedShared(SCOPE, 2, "capture", null, candidate);
        f.executions.joinedShared(SCOPE, 2, "capture", null, other);
        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.consumers, never()).detach(any(), anyLong(), any());
        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.consumers).detach(candidate.context(), candidate.revision(), CLAIM);
        verify(f.consumers, never()).detach(eq(other.context()), anyLong(), any());
        verify(f.bindings).abort(SCOPE, 2);
    }

    @Test
    void retryWithAnExistingSinkRetainsItsRosterAndRollsBackOnlyTheNewSource() {
        var f = new Fixture();
        var sink = privateBinding(TARGET, OLD_HASH);
        var partial = state(1, List.of(sink), null);
        when(f.intents.load(SCOPE.pipelineId())).thenReturn(Optional.of(START));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(partial));
        var selection = f.executions.selection(SCOPE, ACTIVE);
        assertThat(selection.current()).containsExactly(sink);
        assertThat(selection.intentRevision()).isEqualTo(START.intentRevision());
        assertThat(selection.prepared()).isTrue();
        var candidate = f.member(CHAIN);
        f.executions.joinedShared(SCOPE, START.intentRevision(), "capture", null, candidate);
        f.executions.prepare(START, List.of(TARGET), CLAIM, ACTIVE);
        var next = new SrsConsumerMembership(candidate.context(), candidate.revision() + 1, false, candidate.tables(), CLAIM);
        when(f.consumers.find(candidate.context().key())).thenReturn(Optional.of(next));
        when(f.consumers.detach(next.context(), next.revision(), CLAIM)).thenReturn(Optional.of(next));
        f.executions.joinedShared(SCOPE, START.intentRevision(), "capture", candidate, next);
        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.consumers).detach(next.context(), next.revision(), CLAIM);
        verify(f.bindings, never()).abort(any(), anyLong());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"failure", "refused", "stop", "publish"})
    void retryAfterFirstAbortOwnsOnlyItsNewReplacementJoin(String outcome) {
        verifyUnpublishedJoin(outcome, Optional.of(state(0, List.of(), null)));
        verifyUnpublishedJoin(outcome, Optional.empty());
    }

    private void verifyUnpublishedJoin(String outcome, Optional<ConnectorRunBindings> roster) {
        var f = new Fixture();
        var first = intent(SCOPE, 1, PipelineState.RUNNING);
        when(f.intents.load(SCOPE.pipelineId())).thenReturn(Optional.of(first));
        when(f.bindings.load(SCOPE)).thenReturn(roster);
        var selection = f.executions.selection(SCOPE, ACTIVE);
        assertThat(selection.intentRevision()).isOne();
        assertThat(selection.prepared()).isTrue();
        var capture = SourceCaptureIdentity.sharedCapture(CHAIN);
        var replacement = new CapturePreparation(PipelineConnectorExecutions.business(SCOPE),
                CapturePreparation.Mode.SHARED_SRS, "srs-recovery-" + "c".repeat(64), capture,
                SourceCaptureIdentity.physical(CONNECTOR, SOURCE.settings()), UUID.randomUUID().toString(),
                CHAIN, UUID.randomUUID().toString());
        when(f.capture.read(replacement.scope(), capture)).thenReturn(Optional.of(replacement));
        f.publishedReplacement(SOURCE.id(), replacement);
        var fresh = f.consumers.forPipeline(SCOPE).getFirst();
        f.executions.joinedShared(SCOPE, 1, capture, null, fresh);
        f.executions.prepare(first, List.of(), CLAIM, ACTIVE);
        var pinned = f.member("second", "srs-recovery-pinned");
        f.executions.joinedShared(SCOPE, 1, "second", null, pinned);
        when(f.consumers.retainsUnpublishedSnapshot(pinned, "second", CLAIM)).thenReturn(true);
        switch (outcome) {
            case "stop" -> f.executions.stopped(STOPPED, CLAIM, ACTIVE);
            case "refused" -> f.executions.refusedBeforeRun(first, CLAIM, ACTIVE);
            case "publish" -> {
                var sink = privateBinding(TARGET, OLD_HASH);
                var token = shared(SOURCE, CHAIN, OLD_HASH).notes();
                when(f.notes.origin(token)).thenReturn(origin(SOURCE, OLD_HASH));
                when(f.notes.originIfPresent(token)).thenReturn(Optional.of(origin(SOURCE, OLD_HASH)));
                when(f.connectors.resolveRetained(f.notes, token, origin(SOURCE, OLD_HASH))).thenReturn(ref(OLD_HASH));
                when(f.notes.originIfPresent(sink.notes())).thenReturn(Optional.of(origin(TARGET, OLD_HASH)));
                f.executions.publish(first, List.of(SOURCE, TARGET), CLAIM, ACTIVE);
                verify(f.bindings).seed(first, List.of(sink));
                f.executions.abandon(first, CLAIM, ACTIVE);
                verify(f.consumers, never()).detach(any(), anyLong(), any());
                return;
            }
            default -> f.executions.abandon(first, CLAIM, ACTIVE);
        }
        verify(f.consumers).detach(fresh.context(), fresh.revision(), CLAIM);
        verify(f.consumers, never()).detach(eq(pinned.context()), anyLong(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,true", "true,false", "false,false"})
    void abandonmentPreservesTheSnapshotForAnExplicitRetry(boolean replaced, boolean witnessed) {
        var f = new Fixture();
        var node = preImageSource(Map.of());
        var original = retainPreFixCapture(f, node);
        var replacement = replaced ? new CapturePreparation(original.scope(), original.mode(),
                "srs-recovery-" + "c".repeat(64), original.captureId(), original.sourceIdentityHash(),
                UUID.randomUUID().toString(), CHAIN, UUID.randomUUID().toString()) : original;
        when(f.capture.read(original.scope(), original.captureId())).thenReturn(Optional.of(replacement));
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        var origin = f.notes.originIfPresent(token).orElseThrow();
        when(f.notes.origin(token)).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, token, origin)).thenReturn(ref(OLD_HASH));
        var sink = privateBinding(TARGET, OLD_HASH);
        var capture = shared(node, CHAIN, OLD_HASH);
        var pending = new Handoff(2, Phase.PREPARED, replaced ? List.of(sink) : List.of(capture, sink), List.of());
        when(f.connectors.resolve(CONNECTOR)).thenReturn(ref(OLD_HASH));
        when(f.notes.prepareOrigin(any(), any())).thenAnswer(call -> call.getArgument(1));
        when(f.bindings.prepare(eq(START), any())).thenAnswer(call -> state(0, List.of(),
                new Handoff(2, Phase.PREPARED, call.getArgument(1), List.of())));
        f.executions.prepare(START, List.of(node, TARGET), CLAIM, ACTIVE);
        verify(f.bindings).prepare(START, pending.candidates());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(0, List.of(), pending)));
        f.publishedReplacement(node.id(), replacement);
        var pinned = f.consumers.forPipeline(SCOPE).getFirst();
        var fresh = f.member("second", "srs-recovery-new");
        if (witnessed) {
            f.executions.joinedShared(SCOPE, 2, replacement.captureId(), null, pinned);
            f.executions.joinedShared(SCOPE, 2, "second", null, fresh);
        }
        when(f.consumers.retainsUnpublishedSnapshot(pinned, replacement.captureId(), CLAIM)).thenReturn(true);
        when(f.consumers.detach(pinned.context(), pinned.revision(), CLAIM)).thenThrow(
                new TapstateException(IoError.SRS_FULL_PREPARATION_UNPROVEN, Map.of("chain", replacement.chainId()), null));

        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.bindings).abort(SCOPE, 2);
        verify(f.consumers, times(witnessed ? 1 : 0)).detach(fresh.context(), fresh.revision(), CLAIM);
        verify(f.consumers, never()).detach(pinned.context(), pinned.revision(), CLAIM);

        var retry = intent(SCOPE, 3, PipelineState.RUNNING);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(0, List.of(),
                new Handoff(3, Phase.REQUESTED, List.of(), List.of()))));
        var expected = pending.candidates();
        if (!replaced) when(f.bindings.seed(retry, List.of(capture))).thenReturn(state(2, List.of(capture),
                new Handoff(3, Phase.REQUESTED, List.of(), List.of())));
        when(f.bindings.prepare(retry, expected)).thenReturn(state(replaced ? 0 : 2, replaced ? List.of() : List.of(capture),
                new Handoff(3, Phase.PREPARED, expected, List.of())));
        f.executions.prepare(retry, List.of(node, TARGET), CLAIM, ACTIVE);
        verify(f.bindings).prepare(retry, expected);
    }

    @Test
    void stopDuringReplacementWaitReleasesOnlyUnpinnedNewMembersAndForgetsTheCommand() {
        var f = new Fixture();
        var fresh = f.member("srs-recovery-new");
        var pinned = f.member("later", "srs-recovery-pinned");
        var existing = f.member("other", "srs-recovery-original");
        var pending = new Handoff(2, Phase.PREPARED, List.of(privateBinding(TARGET, OLD_HASH)), List.of());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(), pending)));
        f.executions.joinedShared(SCOPE, 2, "first", null, fresh);
        f.executions.joinedShared(SCOPE, 2, "second", null, pinned);
        f.executions.joinedShared(SCOPE, 2, "third", existing, existing);
        when(f.consumers.retainsUnpublishedSnapshot(pinned, "second", CLAIM)).thenReturn(true);
        f.executions.stopped(START, CLAIM, ACTIVE);
        verify(f.consumers, never()).detach(any(), anyLong(), any());
        f.executions.stopped(STOPPED, CLAIM, ACTIVE);
        verify(f.consumers).detach(fresh.context(), fresh.revision(), CLAIM);
        verify(f.consumers, never()).detach(eq(pinned.context()), anyLong(), any());
        verify(f.consumers, never()).detach(eq(existing.context()), anyLong(), any());
        verify(f.bindings).abort(SCOPE, 2);
        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.consumers, times(1)).detach(any(), anyLong(), any());
    }

    @Test
    void generationChangeCannotTransferOrDiscardAnExistingReadersPosition() {
        var f = new Fixture();
        var member = f.member("srs-recovery-current");
        var previous = new PipelineIntentScope("cluster", 1, "cache", "flow", 6);
        var old = new SrsConsumerMembership(new SrsConsumerContext(member.context().key(), 6),
                1, false, member.tables(), CLAIM);
        f.executions.joinedShared(previous, 2, "first", null, old);
        var pending = new Handoff(2, Phase.PREPARED, List.of(privateBinding(TARGET, OLD_HASH)), List.of());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(), pending)));
        f.executions.prepare(START, List.of(), CLAIM, ACTIVE);
        f.executions.joinedShared(SCOPE, 2, "first", member, member);
        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.consumers, never()).detach(any(), anyLong(), any());
        verify(f.bindings).abort(SCOPE, 2);
    }

    @Test
    void aStaleStopCannotAbortTheSubsequentExplicitStart() {
        var f = new Fixture();
        var retained = List.of(privateBinding(TARGET, OLD_HASH));
        long laterStart = STOPPED.intentRevision() + 1;
        var requested = new Handoff(laterStart, Phase.REQUESTED, List.of(), List.of());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, retained, requested)));

        f.executions.stopped(STOPPED, CLAIM, ACTIVE);

        verify(f.bindings, never()).abort(SCOPE, laterStart);
        verify(f.bindings, never()).complete(SCOPE, laterStart);
        verifyNoInteractions(f.consumers);
    }

    @Test
    void keepingStopReleasesUnpinnedCandidatesAndRetainsTheOriginalSharedCoordinates() {
        var f = new Fixture();
        var pinned = shared(SOURCE, "mcv-pinned", OLD_HASH);
        var later = new PipelineConnectorExecutions.Node("later", SOURCE.purpose(), CONNECTOR, SOURCE.settings(), "other");
        var unpinned = shared(later, "mcv-unpinned", NEW_HASH);
        var pending = new Handoff(2, Phase.PREPARED, List.of(pinned, unpinned), List.of());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(privateBinding(TARGET, OLD_HASH)), pending)));
        var member = f.member(pinned.chainId());
        var other = f.member(later.id(), unpinned.chainId());
        when(f.consumers.retainsUnpublishedSnapshot(member, pinned.captureId(), CLAIM)).thenReturn(true);

        f.executions.stopped(STOPPED, CLAIM, ACTIVE);

        var order = inOrder(f.consumers, f.bindings);
        order.verify(f.consumers).detach(other.context(), other.revision(), CLAIM);
        order.verify(f.bindings).retainForRetry(STOPPED, pending, List.of(pinned));
        verify(f.consumers, never()).detach(member.context(), member.revision(), CLAIM);
        verify(f.bindings, never()).abort(any(), anyLong());
        verify(f.bindings, never()).publish(any());
    }

    @Test
    void clearingStopLeavesAnUnpublishedRosterToTheRebuild() {
        var f = new Fixture();
        var clearing = new PipelineIntentSnapshot(SCOPE, STOPPED.intentRevision(),
                new DesiredState(SCOPE.pipelineId(), PipelineState.STOPPED, "pinned", true, null, false));
        var pending = new Handoff(2, Phase.PREPARED, List.of(shared(SOURCE, CHAIN, OLD_HASH)), List.of());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(), pending)));

        f.executions.stopped(clearing, CLAIM, ACTIVE);

        verifyNoInteractions(f.consumers);
        verify(f.bindings, never()).abort(any(), anyLong());
        verify(f.bindings, never()).retainForRetry(any(), any(), any());
    }

    @Test
    void aRetryUsesThePinnedArtifactEvenWhenTheDefaultArtifactHasChanged() {
        var f = new Fixture();
        var source = new PipelineConnectorExecutions.Node(SOURCE.id(), SOURCE.purpose(), SOURCE.connectorId(),
                SOURCE.settings(), CHAIN, null, null, CHAIN, SOURCE.id(), Set.of("orders"));
        var pinned = shared(source, "mcv-pinned", OLD_HASH);
        var member = f.member(pinned.chainId());
        var retained = new Handoff(3, Phase.PREPARED, List.of(pinned), List.of());
        var retry = intent(SCOPE, 4, PipelineState.RUNNING);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(), retained)));
        when(f.notes.origin(pinned.notes())).thenReturn(origin(source, OLD_HASH));
        when(f.consumers.retainsUnpublishedSnapshot(member, pinned.captureId(), CLAIM)).thenReturn(true);
        when(f.bindings.prepare(retry, List.of(pinned))).thenReturn(
                state(1, List.of(), new Handoff(4, Phase.PREPARED, List.of(pinned), List.of())));

        f.executions.stopped(retry, CLAIM, ACTIVE);
        f.executions.prepare(retry, List.of(source), CLAIM, ACTIVE);

        verify(f.connectors).resolveRetained(f.notes, pinned.notes(), origin(source, OLD_HASH));
        verify(f.connectors, never()).resolve(CONNECTOR);
        verify(f.bindings).prepare(retry, List.of(pinned));
        verify(f.bindings, never()).abort(any(), anyLong());
        verify(f.consumers, never()).detach(any(), anyLong(), any());

        var changed = new PipelineConnectorExecutions.Node(source.id(), source.purpose(), source.connectorId(),
                source.settings(), CHAIN, null, null, CHAIN, source.id(), Set.of("orders", "new_table"));
        assertThatThrownBy(() -> f.executions.prepare(retry, List.of(changed), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        verify(f.bindings, times(1)).prepare(any(), any());
    }

    @Test
    void stoppingAfterPublicationFinishesTheOldHandoffUsingItsRevision() {
        var f = new Fixture();
        var old = List.of(shared(SOURCE, CHAIN, OLD_HASH));
        var effective = List.of(shared(SOURCE, "mcv-candidate", NEW_HASH));
        var published = state(2, effective, new Handoff(2, Phase.PUBLISHED, effective, old));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(published));
        var retired = f.member(CHAIN);
        f.executions.stopped(STOPPED, CLAIM, ACTIVE);
        verify(f.consumers).detach(retired.context(), retired.revision(), CLAIM);
        verify(f.bindings).complete(SCOPE, 2);
        verify(f.bindings, never()).abort(any(), anyLong());
    }

    @Test
    void abandonAndStoppedAbortAPreparedHandoffWhenNoConsumerMembershipExists() {
        for (boolean stopPath : List.of(false, true)) {
            var f = new Fixture();
            var staged = List.of(shared(SOURCE, CHAIN, NEW_HASH));
            var prepared = state(0, List.of(), new Handoff(2, Phase.PREPARED, staged, List.of()));
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(prepared));
            when(f.consumers.findMembership(key(CHAIN))).thenReturn(Optional.empty());
            when(f.consumers.find(key(CHAIN))).thenThrow(
                    new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", CHAIN), null));

            if (stopPath) f.executions.stopped(STOPPED, CLAIM, ACTIVE);
            else f.executions.abandon(START, CLAIM, ACTIVE);

            verify(f.consumers).findMembership(key(CHAIN));
            verify(f.consumers, never()).find(key(CHAIN));
            verify(f.consumers, never()).detach(any(), anyLong(), any());
            verify(f.bindings).abort(SCOPE, 2);
        }
    }

    @Test
    void abandonAndStoppedPropagateConsumerUnavailableWhenAnActiveMembershipHasNoVerifiableChain() {
        for (boolean stopPath : List.of(false, true)) {
            var f = new Fixture();
            var staged = List.of(shared(SOURCE, CHAIN, NEW_HASH));
            var prepared = state(0, List.of(), new Handoff(2, Phase.PREPARED, staged, List.of()));
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(prepared));
            var active = new SrsConsumerMembership(
                    new SrsConsumerContext(key(CHAIN), SCOPE.stateGeneration()), 4, false, Set.of("orders"), CLAIM);
            when(f.consumers.findMembership(key(CHAIN))).thenReturn(Optional.of(active));
            when(f.consumers.find(key(CHAIN))).thenThrow(
                    new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", CHAIN), null));

            assertThatThrownBy(() -> {
                if (stopPath) f.executions.stopped(STOPPED, CLAIM, ACTIVE);
                else f.executions.abandon(START, CLAIM, ACTIVE);
            }).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));

            verify(f.consumers).findMembership(key(CHAIN));
            verify(f.consumers).find(key(CHAIN));
            verify(f.consumers, never()).detach(any(), anyLong(), any());
            verify(f.bindings, never()).abort(any(), anyLong());
        }
    }

    @Test
    void abandonAndStoppedPropagateConsumerUnavailableWhenMembershipLookupDetectsOrphanProgress() {
        for (boolean stopPath : List.of(false, true)) {
            var f = new Fixture();
            var staged = List.of(shared(SOURCE, CHAIN, NEW_HASH));
            var prepared = state(0, List.of(), new Handoff(2, Phase.PREPARED, staged, List.of()));
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(prepared));
            when(f.consumers.findMembership(key(CHAIN))).thenThrow(
                    new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", CHAIN), null));

            assertThatThrownBy(() -> {
                if (stopPath) f.executions.stopped(STOPPED, CLAIM, ACTIVE);
                else f.executions.abandon(START, CLAIM, ACTIVE);
            }).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));

            verify(f.consumers).findMembership(key(CHAIN));
            verify(f.consumers, never()).find(key(CHAIN));
            verify(f.consumers, never()).detach(any(), anyLong(), any());
            verify(f.bindings, never()).abort(any(), anyLong());
        }
    }

    @Test
    void abandonAndStoppedValidateChainRelationsWhenTheCandidateMembershipIsAlreadyDetached() {
        for (boolean stopPath : List.of(false, true)) {
            var f = new Fixture();
            var staged = List.of(shared(SOURCE, CHAIN, NEW_HASH));
            var prepared = state(0, List.of(), new Handoff(2, Phase.PREPARED, staged, List.of()));
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(prepared));
            var detached = new SrsConsumerMembership(
                    new SrsConsumerContext(key(CHAIN), SCOPE.stateGeneration()), 5, true, Set.of(), CLAIM);
            when(f.consumers.findMembership(key(CHAIN))).thenReturn(Optional.of(detached));
            when(f.consumers.find(key(CHAIN))).thenReturn(Optional.of(detached));

            if (stopPath) f.executions.stopped(STOPPED, CLAIM, ACTIVE);
            else f.executions.abandon(START, CLAIM, ACTIVE);

            verify(f.consumers).findMembership(key(CHAIN));
            verify(f.consumers).find(key(CHAIN));
            verify(f.consumers, never()).detach(any(), anyLong(), any());
            verify(f.bindings).abort(SCOPE, 2);
        }
    }

    @Test
    void abandonAndStoppedPropagateConsumerUnavailableWhenADetachedMembershipHasInconsistentChainRelations() {
        for (boolean stopPath : List.of(false, true)) {
            var f = new Fixture();
            var staged = List.of(shared(SOURCE, CHAIN, NEW_HASH));
            var prepared = state(0, List.of(), new Handoff(2, Phase.PREPARED, staged, List.of()));
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(prepared));
            var detached = new SrsConsumerMembership(
                    new SrsConsumerContext(key(CHAIN), SCOPE.stateGeneration()), 5, true, Set.of(), CLAIM);
            when(f.consumers.findMembership(key(CHAIN))).thenReturn(Optional.of(detached));
            when(f.consumers.find(key(CHAIN))).thenThrow(
                    new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", CHAIN), null));

            assertThatThrownBy(() -> {
                if (stopPath) f.executions.stopped(STOPPED, CLAIM, ACTIVE);
                else f.executions.abandon(START, CLAIM, ACTIVE);
            }).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));

            verify(f.consumers).findMembership(key(CHAIN));
            verify(f.consumers).find(key(CHAIN));
            verify(f.consumers, never()).detach(any(), anyLong(), any());
            verify(f.bindings, never()).abort(any(), anyLong());
        }
    }

    @Test
    void stoppedInspectionUsesEachNodesRetainedArtifactAndRechecksItsOrigin() {
        var f = new Fixture();
        var input = shared(SOURCE, CHAIN, NEW_HASH);
        var output = privateBinding(TARGET, OLD_HASH);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(input, output), null)));
        when(f.notes.origin(input.notes())).thenReturn(origin(SOURCE, NEW_HASH));
        when(f.notes.origin(output.notes())).thenReturn(origin(TARGET, OLD_HASH));
        when(f.connectors.resolve(CONNECTOR, NEW_HASH)).thenReturn(ref(NEW_HASH));
        when(f.connectors.resolve(CONNECTOR, OLD_HASH)).thenReturn(ref(OLD_HASH));
        var fence = new ExecutionFence(SCOPE, CLAIM);
        var nodes = List.of(SOURCE, TARGET);
        var chains = Map.of(SOURCE.id(), CHAIN);
        var pinned = f.executions.stopped(fence, nodes, chains, ACTIVE);
        assertThat(pinned.source(SOURCE.id()).contentHash()).isEqualTo(NEW_HASH);
        assertThat(pinned.target(TARGET.id()).contentHash()).isEqualTo(OLD_HASH);
        pinned.requireCurrent().run();
        verify(f.connectors, never()).resolve(CONNECTOR);
        verify(f.connectors, never()).resolveRetained(any(), any(), any());
        assertThatThrownBy(() -> f.executions.stopped(fence, nodes, Map.of(SOURCE.id(), "other"), ACTIVE))
                .isInstanceOf(TapstateException.class);
        when(f.notes.origin(output.notes())).thenReturn(origin(SOURCE, OLD_HASH));
        assertThatThrownBy(pinned.requireCurrent()::run).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> f.executions.stopped(fence, nodes, chains, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_ORIGIN_MISMATCH));
    }

    @Test
    void retainedSinkReadinessUsesTheOriginalHashAndRejectsAChangedOrigin() {
        var f = new Fixture();
        var retained = privateBinding(TARGET, OLD_HASH);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(retained), null)));
        var originalOrigin = origin(TARGET, OLD_HASH);
        when(f.notes.originIfPresent(retained.notes())).thenReturn(Optional.of(originalOrigin));
        when(f.connectors.resolveRetained(f.notes, retained.notes(), originalOrigin)).thenReturn(ref(OLD_HASH));
        assertThat(f.executions.retainedSinkHashes(START, List.of(TARGET), ACTIVE)).containsEntry(CONNECTOR, OLD_HASH);
        verify(f.connectors).resolveRetained(f.notes, retained.notes(), originalOrigin);
        verify(f.connectors, never()).resolve(CONNECTOR);

        when(f.notes.originIfPresent(retained.notes())).thenReturn(Optional.of(origin(TARGET, NEW_HASH)));
        assertThatThrownBy(() -> f.executions.retainedSinkHashes(START, List.of(TARGET), ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        refused -> assertThat(refused.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
    }

    @Test
    void initiallyPublishedPrivateBindingKeepsTheObservedArtifactWithoutSelectingLatest() {
        var f = new Fixture();
        var original = privateBinding(TARGET, OLD_HASH);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.empty());
        when(f.notes.originIfPresent(original.notes())).thenReturn(Optional.of(origin(TARGET, OLD_HASH)));

        f.executions.publish(START, List.of(TARGET), CLAIM, ACTIVE);
        verify(f.bindings).seed(START, List.of(original));
        verify(f.connectors).resolveRetained(f.notes, original.notes(), origin(TARGET, OLD_HASH));
        verify(f.connectors, never()).resolve(CONNECTOR);
    }

    @Test
    void aDormantSharedMemberCannotDowngradeAnUnboundDirectReader() {
        var f = new Fixture();
        var resource = new SourceResource(SOURCE.id(), null, CONNECTOR, SOURCE.settings(), SourceMode.CDC,
                List.of(TableRef.literal("orders")), new Srs("orders", null, null, null, true), null);
        var direct = new PipelineConnectorExecutions.Node(SOURCE.id(), SOURCE.purpose(), CONNECTOR, SOURCE.settings(),
                null, Map.of(), null, null, SOURCE.id(), Set.of("orders"), null, resource);
        f.directSources = Set.of(direct.id());
        var original = shared(SOURCE, CHAIN, OLD_HASH);
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var prepared = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS,
                CHAIN, original.captureId(), SourceCaptureIdentity.physical(CONNECTOR, SOURCE.settings()), UUID.randomUUID().toString());
        when(f.capture.read(scope, original.captureId())).thenReturn(Optional.of(prepared));
        when(f.notes.origin(original.notes())).thenReturn(origin(SOURCE, OLD_HASH));
        var member = f.member(CHAIN);
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        var effective = List.of(privateBinding(TARGET, NEW_HASH));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, effective,
                new Handoff(2, Phase.REQUESTED, List.of(), List.of()))));
        var token = privateBinding(direct, OLD_HASH).notes();
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(origin(direct, OLD_HASH)));
        when(f.notes.prepareOrigin(token, origin(direct, OLD_HASH))).thenReturn(origin(direct, OLD_HASH));
        when(f.bindings.prepare(eq(START), any())).thenAnswer(call -> state(1, effective,
                new Handoff(2, Phase.PREPARED, call.getArgument(1), List.of())));

        assertThatThrownBy(() -> f.executions.prepare(START, List.of(direct), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        verify(f.bindings).prepare(START, List.of(privateBinding(direct, NEW_HASH)));
        verify(f.notes, never()).prepareOrigin(any(), any());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @Test
    void legacySharedBindingComesFromThisPipelinesOriginalAttachedMember() {
        var f = new Fixture();
        var original = shared(SOURCE, CHAIN, OLD_HASH);
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var prepared = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS,
                CHAIN, original.captureId(), SourceCaptureIdentity.physical(SOURCE.connectorId(), SOURCE.settings()), UUID.randomUUID().toString());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.empty());
        when(f.capture.read(scope, original.captureId())).thenReturn(Optional.of(prepared));
        when(f.notes.origin(original.notes())).thenReturn(origin(SOURCE, OLD_HASH));
        var originalMember = f.member(CHAIN);
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(originalMember));

        f.executions.publish(START, List.of(SOURCE), CLAIM, ACTIVE);
        verify(f.bindings).seed(START, List.of(original));
        verify(f.connectors).resolveRetained(f.notes, original.notes(), origin(SOURCE, OLD_HASH));
        verify(f.connectors, never()).resolve(CONNECTOR);

        var detached = new SrsConsumerMembership(originalMember.context(), originalMember.revision() + 1,
                true, Set.of(), CLAIM);
        when(f.consumers.findMembership(key(CHAIN))).thenReturn(Optional.of(detached));
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(detached));
        f.executions.publish(START, List.of(SOURCE), CLAIM, ACTIVE);
        verify(f.bindings, times(1)).seed(START, List.of(original));
        verify(f.consumers, times(1)).find(key(CHAIN));
    }

    @Test
    void recoveryAcceptsEquivalentLegacySharedAndPipelineOrigins() {
        var f = new Fixture();
        var node = preImageSource(Map.of());
        var token = new RequiredNoteScope(node.privateOwner(SCOPE), 1);
        var required = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), Map.of());
        when(f.notes.origin(token)).thenReturn(required);
        when(f.connectors.resolveRetained(f.notes, token, required)).thenReturn(preImageRef());
        when(f.capture.inspectSharedOrigin(PipelineConnectorExecutions.business(SCOPE), node.id(),
                "source-hash", SCOPE.pipelineId(), "pipeline-hash")).thenReturn(Optional.of(origin(node, NEW_HASH)));
        assertThat(f.executions.recoveryBinding(SCOPE, node, "source-hash", "pipeline-hash", ACTIVE)).isNull();
    }

    @Test
    void aContinuedFullReopensTheSameMemberWithoutChangingItsAuthoredPrivateOrigin() {
        var f = new Fixture();
        var node = preImageSource(Map.of("preImage", true));
        retainPreFixCapture(f, node);
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        var source = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), Map.of());
        var previous = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), node.nodeConfig());
        var privateNotes = new RequiredNoteScope(node.privateOwner(SCOPE), 1);
        when(f.notes.origin(privateNotes)).thenReturn(previous);
        when(f.notes.origin(token)).thenReturn(source);
        when(f.connectors.resolveRetained(f.notes, token, source)).thenReturn(preImageRef());
        var member = f.member(CHAIN);
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        assertThat(f.executions.recoveryBinding(SCOPE, node, "source", "pipeline", ACTIVE).chainId()).isEqualTo(CHAIN);
        var conflict = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), Map.of("preImage", false));
        when(f.notes.origin(privateNotes)).thenReturn(conflict);
        assertThatThrownBy(() -> f.executions.recoveryBinding(SCOPE, node, "source", "pipeline", ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @Test
    void recoveryCannotCreateASeparateChainForTheRetainedPrivateHash() {
        var f = new Fixture();
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var privateNotes = new RequiredNoteScope(SOURCE.privateOwner(SCOPE), 1);
        var retained = origin(SOURCE, OLD_HASH);
        when(f.notes.origin(privateNotes)).thenReturn(retained);
        when(f.capture.inspectSharedOrigin(scope, SOURCE.id(), "source-hash", SCOPE.pipelineId(), "pipeline-hash"))
                .thenReturn(Optional.of(retained));
        assertThat(f.executions.recoveryBinding(SCOPE, SOURCE, "source-hash", "pipeline-hash", ACTIVE)).isNull();
        verify(f.connectors, never()).resolveRetained(any(), any(), any());

        when(f.capture.inspectSharedOrigin(scope, SOURCE.id(), "source-hash", SCOPE.pipelineId(), "pipeline-hash"))
                .thenReturn(Optional.of(origin(SOURCE, NEW_HASH)));
        when(f.connectors.resolveRetained(f.notes, privateNotes, retained)).thenReturn(ref(OLD_HASH));
        assertThatThrownBy(() -> f.executions.recoveryBinding(SCOPE, SOURCE, "source-hash", "pipeline-hash", ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.connectors, never()).resolve(CONNECTOR);
    }

    @Test
    void firstSharedStartJoinsOnlyAChainBoundToItsSelectedArtifact() {
        var f = new Fixture();
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var olderChain = shared(SOURCE, CHAIN, OLD_HASH);
        var prep = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS,
                CHAIN, olderChain.captureId(), "mc-" + OLD_HASH, UUID.randomUUID().toString());
        when(f.capture.read(scope, olderChain.captureId())).thenReturn(Optional.of(prep));
        var first = intent(SCOPE, 1, PipelineState.RUNNING);
        var requested = state(0, List.of(), new Handoff(1, Phase.REQUESTED, List.of(), List.of()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(requested));
        when(f.bindings.prepare(eq(first), any())).thenAnswer(call -> state(0, List.of(),
                new Handoff(1, Phase.PREPARED, call.getArgument(1), List.of())));

        when(f.notes.originIfPresent(olderChain.notes())).thenReturn(Optional.of(origin(SOURCE, OLD_HASH)));
        assertThatThrownBy(() -> f.executions.prepare(first, List.of(SOURCE), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.bindings, never()).prepare(any(), any());

        when(f.notes.originIfPresent(olderChain.notes())).thenReturn(Optional.of(origin(SOURCE, NEW_HASH)));
        f.executions.prepare(first, List.of(SOURCE), CLAIM, ACTIVE);
        verify(f.bindings).prepare(first, List.of(shared(SOURCE, CHAIN, NEW_HASH)));
    }

    @Test
    void restartingALegacySharedReaderKeepsItsOriginalConnectorArtifact() {
        var f = new Fixture();
        var source = isolatedSource();
        var old = shared(source, CHAIN, OLD_HASH);
        var requested = state(1, List.of(old), new Handoff(2, Phase.REQUESTED, List.of(), List.of()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(requested));
        when(f.bindings.prepare(START, List.of(old))).thenReturn(
                state(1, List.of(old), new Handoff(2, Phase.PREPARED, List.of(old), List.of())));
        when(f.notes.origin(old.notes())).thenReturn(origin(source, OLD_HASH));

        f.executions.prepare(START, List.of(source), CLAIM, ACTIVE);

        verify(f.bindings).prepare(START, List.of(old));
        verify(f.connectors).resolveRetained(f.notes, old.notes(), origin(source, OLD_HASH));
        verify(f.connectors, never()).resolve(CONNECTOR);
    }

    @Test
    void aNewSharedReaderUsesTheIsolatedChainEvenWhenTheLegacyPreparationExists() {
        var f = new Fixture();
        var source = isolatedSource();
        var scope = PipelineConnectorExecutions.business(SCOPE);
        String legacyCapture = SourceCaptureIdentity.sharedCapture(CHAIN);
        var legacy = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS, CHAIN, legacyCapture,
                SourceCaptureIdentity.physical(CONNECTOR, source.settings()), UUID.randomUUID().toString());
        when(f.capture.read(scope, legacyCapture)).thenReturn(Optional.of(legacy));
        when(f.consumers.find(key(CHAIN))).thenThrow(
                new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", CHAIN), null));
        var first = intent(SCOPE, 1, PipelineState.RUNNING);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(0, List.of(), new Handoff(1, Phase.REQUESTED, List.of(), List.of()))));
        var selected = shared(source, source.canonicalSharedChain(), NEW_HASH);
        when(f.bindings.prepare(first, List.of(selected))).thenReturn(
                state(0, List.of(), new Handoff(1, Phase.PREPARED, List.of(selected), List.of())));

        f.executions.prepare(first, List.of(source), CLAIM, ACTIVE);

        verify(f.consumers).findMembership(key(CHAIN));
        verify(f.consumers, never()).find(key(CHAIN));
        verify(f.bindings).prepare(first, List.of(selected));
        verify(f.connectors, never()).resolveRetained(any(), any(), any());
    }

    @Test
    void refusingAChangedSharedChainDoesNotReuseTheBindingOrPrepareAHandoff() {
        var f = new Fixture();
        var source = isolatedSource();
        String versioned = SourceCaptureIdentity.versionedSharedChain(source.canonicalSharedChain(), NEW_HASH, null);
        var old = shared(source, versioned, NEW_HASH);
        var changed = new PipelineConnectorExecutions.Node(source.id(), source.purpose(), source.connectorId(),
                source.settings(), "mcp-edited-key", source.nodeConfig(), "mck-edited-key");
        when(f.notes.origin(old.notes())).thenReturn(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, ref(NEW_HASH), source.settings(), source.nodeConfig()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(1, List.of(old), new Handoff(2, Phase.REQUESTED, List.of(), List.of()))));

        assertThatThrownBy(() -> f.executions.prepare(START, List.of(changed), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.connectors, never()).resolve(CONNECTOR);
    }

    @Test
    void restartingACompatibleVersionedCaptureKeepsItsBindingAcrossIntentRevisions() {
        var f = new Fixture();
        var source = isolatedSource();
        String versioned = SourceCaptureIdentity.versionedSharedChain(source.canonicalSharedChain(), NEW_HASH,
                PipelineConnectorExecutions.discriminator(SCOPE, 2));
        var old = shared(source, versioned, NEW_HASH);
        var restart = intent(SCOPE, 4, PipelineState.RUNNING);
        when(f.notes.origin(old.notes())).thenReturn(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, ref(NEW_HASH), source.settings(), source.nodeConfig()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(2, List.of(old), new Handoff(4, Phase.REQUESTED, List.of(), List.of()))));
        when(f.bindings.prepare(restart, List.of(old))).thenReturn(
                state(2, List.of(old), new Handoff(4, Phase.PREPARED, List.of(old), List.of())));

        f.executions.prepare(restart, List.of(source), CLAIM, ACTIVE);

        verify(f.bindings).prepare(restart, List.of(old));
        verifyNoInteractions(f.consumers);
    }

    @Test
    void oldVersionedBindingKeepsItsLegacyArtifactOnlyWhileNodeValuesMatch() {
        var f = new Fixture();
        var source = isolatedSource();
        String versioned = SourceCaptureIdentity.versionedSharedChain(CHAIN, OLD_HASH, null);
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, versioned), 1);
        var old = new Binding(source.id(), source.purpose(), CONNECTOR, "1.0", OLD_HASH, token,
                SourceCaptureIdentity.sharedCapture(versioned), versioned);
        when(f.notes.origin(old.notes())).thenReturn(origin(source, OLD_HASH));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(1, List.of(old), new Handoff(2, Phase.REQUESTED, List.of(), List.of()))));
        when(f.bindings.prepare(START, List.of(old))).thenReturn(
                state(1, List.of(old), new Handoff(2, Phase.PREPARED, List.of(old), List.of())));

        f.executions.prepare(START, List.of(source), CLAIM, ACTIVE);
        verify(f.bindings).prepare(START, List.of(old));
        verify(f.connectors).resolveRetained(f.notes, old.notes(), origin(source, OLD_HASH));

        var changed = new PipelineConnectorExecutions.Node(source.id(), source.purpose(), CONNECTOR,
                source.settings(), source.canonicalSharedChain(), Map.of("database", "another"), source.legacySharedChain());
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(changed), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        verify(f.bindings, times(1)).prepare(START, List.of(old));
    }

    private static PipelineConnectorExecutions.Node isolatedSource() {
        return new PipelineConnectorExecutions.Node(SOURCE.id(), SOURCE.purpose(), CONNECTOR, SOURCE.settings(),
                SourceCaptureIdentity.pipelineShared(CONNECTOR, SOURCE.settings(), "orders", Map.of()), Map.of(), CHAIN);
    }

    @Test
    void newReadersCannotSilentlyJoinOrWorkAroundARetainedCaptureWithoutRequiredPreImages() {
        for (Map<String, Object> nodeConfig : List.of(Map.<String, Object>of(), Map.<String, Object>of("preImage", true))) {
            var f = new Fixture();
            var authored = preImageSource(nodeConfig);
            var source = new PipelineConnectorExecutions.Node("orders-alias", authored.purpose(), authored.connectorId(),
                    authored.settings(), authored.canonicalSharedChain(), authored.nodeConfig(), authored.legacySharedChain(),
                    authored.sourceSharedChain(), "orders-source", Set.of(), authored.subscriptionChain());
            var preparation = retainPreFixCapture(f, source);
            var context = new SrsConsumerContext(new SrsConsumerKey(CHAIN, "existing-reader", source.id()), 1);
            var existingClaim = new WorkloadClaimFence(
                    new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "existing-reader"),
                    CLAIM.owner(), CLAIM.claimGeneration(), 1, CLAIM.topologyRevision());
            when(f.consumers.attached(CHAIN)).thenReturn(new io.tapstate.spi.store.SrsConsumerTopology(
                    preparation.scope(), CHAIN, 1, List.of(new SrsConsumerMembership(context, 1, false, Set.of("orders"), existingClaim))));

            assertThatThrownBy(() -> f.executions.prepare(START, List.of(source), CLAIM, ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                        assertThat(error.args()).containsEntry("source", "orders-source")
                                .containsEntry("capture", preparation.captureId()).containsEntry("pipelines", "existing-reader");
                    });
            verify(f.bindings, never()).prepare(any(), any());
            verify(f.connectors, never()).retain(any());
            verify(f.connectors, never()).markBound(any(), any(), any());
            verify(f.notes, never()).prepareOrigin(any(), any());
        }
    }

    @Test
    void anAbsentRosterCannotClaimAnInactiveForeignOrRecoveredStart() {
        var f = new Fixture();
        var other = new PipelineIntentScope("cluster", 1, "cache", "flow", 8);
        when(f.intents.load(SCOPE.pipelineId())).thenReturn(Optional.of(STOPPED),
                Optional.of(intent(other, 4, PipelineState.RUNNING)));
        assertThat(f.executions.selection(SCOPE, ACTIVE)).isEqualTo(PipelineConnectorExecutions.Selection.EMPTY);
        assertThat(f.executions.selection(SCOPE, ACTIVE)).isEqualTo(PipelineConnectorExecutions.Selection.EMPTY);

        var recovered = new Fixture(Duration.ofSeconds(30), true);
        when(recovered.intents.load(SCOPE.pipelineId())).thenReturn(Optional.of(START));
        assertThat(recovered.executions.selection(SCOPE, ACTIVE)).isEqualTo(PipelineConnectorExecutions.Selection.EMPTY);
    }

    @Test
    void aRetriedStartAfterAbortCannotBypassTheSourceSettings() {
        var f = new Fixture();
        var reader = preImageSource(Map.of("preImage", false));
        var first = intent(SCOPE, 1, PipelineState.RUNNING);
        var requested = state(0, List.of(), new Handoff(1, Phase.REQUESTED, List.of(), List.of()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(requested));
        assertThatThrownBy(() -> f.executions.prepare(first, List.of(reader), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        f.executions.abandon(first, CLAIM, ACTIVE);
        verify(f.bindings).abort(SCOPE, 1);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(0, List.of(), null)));
        assertThatThrownBy(() -> f.executions.prepare(first, List.of(reader), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.empty());
        assertThatThrownBy(() -> f.executions.prepare(first, List.of(reader), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.capture, never()).issueFirstCreate(any());
    }

    @Test
    void anAbortedReaderCanRetryOnlyOnTheSameSourceArtifact() {
        var f = new Fixture();
        var reader = preImageSource(Map.of("preImage", true));
        retainPreFixCapture(f, reader);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(0, List.of(), null)));
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        var previous = new ConnectorRef(List.of(), "unused", "1.0", null, preImageRef().spec(), OLD_HASH, false);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(
                ConnectorNoteOrigin.capturePipeline(CONNECTOR, previous, reader.settings(), Map.of())));
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(reader), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        when(f.connectors.resolve(CONNECTOR)).thenReturn(previous);
        assertThat(f.executions.prepare(START, List.of(reader), CLAIM, ACTIVE))
                .containsEntry(reader.id(), shared(reader.subscription(), CHAIN, OLD_HASH));
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.connectors, never()).retain(any());
    }

    @Test
    void incompatibleFalseIsRefusedAndCompatibleSettingsReuseTheSourceLog() {
        var f = new Fixture();
        var disabled = preImageSource(Map.of("preImage", false));
        retainPreFixCapture(f, disabled);
        prepareEmptySelection(f);
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(disabled), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.consumers).forPipeline(SCOPE);
        org.mockito.Mockito.verifyNoMoreInteractions(f.consumers);

        var enabled = new Fixture();
        var source = preImageSource(Map.of());
        retainPreFixCapture(enabled, source);
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        when(enabled.notes.originIfPresent(token)).thenReturn(Optional.of(ConnectorNoteOrigin.capturePipeline(CONNECTOR,
                preImageRef(), source.settings(), Map.of())));
        prepareEmptySelection(enabled);
        enabled.executions.prepare(START, List.of(source), CLAIM, ACTIVE);
        verify(enabled.bindings).prepare(eq(START), any());
        verify(enabled.consumers).forPipeline(SCOPE);
        org.mockito.Mockito.verifyNoMoreInteractions(enabled.consumers);
    }

    @Test
    void anEmptyRetiredNoteGenerationStillRefusesTheReader() {
        var f = new Fixture();
        var source = preImageSource(Map.of());
        retainPreFixCapture(f, source);
        var owner = PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN);
        when(f.notes.open(owner)).thenReturn(new RequiredNoteScope(owner, 2));

        assertThatThrownBy(() -> f.executions.prepare(START, List.of(source), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        refused -> assertThat(refused.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
        verify(f.bindings, never()).prepare(any(), any());
    }

    @Test
    void anUnfinishedOriginDefersBindingSelectionUntilTheSameCaptureIsReadable() {
        var f = new Fixture();
        var source = new PipelineConnectorExecutions.Node(SOURCE.id(), SOURCE.purpose(), CONNECTOR,
                SOURCE.settings(), CHAIN, Map.of(), null);
        var nodes = List.of(source);
        retainPreFixCapture(f, source);
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.empty());

        for (int pass = 0; pass < 2; pass++) {
            assertThatThrownBy(() -> f.executions.prepare(START, nodes, CLAIM, ACTIVE))
                    .isInstanceOf(RingNotOpenYet.class);
        }
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.connectors, never()).retain(any());

        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, preImageRef(), source.settings(), source.nodeConfig())));
        prepareEmptySelection(f);
        f.executions.prepare(START, nodes, CLAIM, ACTIVE);

        verify(f.bindings).prepare(START, List.of(shared(source, CHAIN, NEW_HASH)));
    }

    @Test
    void anOriginThatOutlastsTheCaptureWaitStillRefusesTheReader() {
        var f = new Fixture(Duration.ZERO);
        var source = preImageSource(Map.of());
        retainPreFixCapture(f, source);
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> f.executions.prepare(START, List.of(source), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        refused -> assertThat(refused.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
        verify(f.bindings, never()).prepare(any(), any());
    }

    @Test
    void planningOriginUsesTheExistingWaitAndFencesAReplacedOrStoppedStart() {
        var f = new Fixture();
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        var pending = new PipelineConnectorExecutions.OriginPending(retainPreFixCapture(f, SOURCE), token);
        var next = intent(SCOPE, START.intentRevision() + 1, PipelineState.RUNNING);
        var stopped = intent(SCOPE, next.intentRevision() + 1, PipelineState.STOPPED);
        when(f.intents.loadForActuation(SCOPE.pipelineId()))
                .thenReturn(Optional.of(START), Optional.of(next), Optional.of(next), Optional.of(stopped));

        assertThat(f.executions.waitForPlanningOrigin(START, pending, ACTIVE)).isInstanceOf(RingNotOpenYet.class);
        assertThat(f.executions.waitForPlanningOrigin(START, pending, ACTIVE)).isInstanceOfSatisfying(
                TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        assertThat(f.executions.waitForPlanningOrigin(next, pending, ACTIVE)).isInstanceOf(RingNotOpenYet.class);
        assertThat(f.executions.waitForPlanningOrigin(next, pending, ACTIVE)).isInstanceOfSatisfying(
                TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));

        var expired = new Fixture(Duration.ZERO);
        when(expired.intents.loadForActuation(SCOPE.pipelineId())).thenReturn(Optional.of(START));
        assertThat(expired.executions.waitForPlanningOrigin(START, pending, ACTIVE)).isInstanceOfSatisfying(
                TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));
    }

    private static PipelineConnectorExecutions.Node preImageSource(Map<String, Object> nodeConfig) {
        return new PipelineConnectorExecutions.Node(SOURCE.id(), SOURCE.purpose(), CONNECTOR,
                Map.of("database", "orders", "preImage", true), nodeConfig.isEmpty() ? CHAIN : "mcn-requested",
                nodeConfig, null, CHAIN, SOURCE.id(), Set.of(), Boolean.FALSE.equals(nodeConfig.get("preImage")) ? "mcn-requested" : CHAIN);
    }

    @Test
    void aNewReaderCannotBypassAnIncompatibleSourceThroughAnotherReadersOldCapture() {
        var f = new Fixture();
        var source = preImageSource(Map.of("preImage", true));
        var old = retainPreFixCapture(f, source);
        var requested = new CapturePreparation(old.scope(), old.mode(), source.canonicalSharedChain(),
                SourceCaptureIdentity.sharedCapture(source.canonicalSharedChain()), old.sourceIdentityHash(), UUID.randomUUID().toString());
        when(f.capture.read(old.scope(), requested.captureId())).thenReturn(Optional.of(requested));
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, requested.canonicalChainId()), 1);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, preImageRef(), source.settings(), source.nodeConfig())));
        prepareEmptySelection(f);

        when(f.consumers.attached(CHAIN)).thenReturn(new io.tapstate.spi.store.SrsConsumerTopology(
                old.scope(), CHAIN, 1, List.of()));
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(source), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @Test
    void aRepeatedValueRequiresTheConnectorToInheritIt() {
        var source = preImageSource(Map.of("preImage", true));
        for (String spec : List.of("{}", "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"string\"}}}}}")) {
            var f = new Fixture();
            when(f.connectors.resolve(CONNECTOR)).thenReturn(
                    new ConnectorRef(List.of(), "unused", "2.0.11", null, spec, NEW_HASH, false));
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                    state(0, List.of(), new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
            assertThatThrownBy(() -> f.executions.prepare(START, List.of(source), CLAIM, ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
            verify(f.bindings, never()).prepare(any(), any());
        }
    }

    @Test
    void aVersionedReaderWithoutARecordedBaseStillProvesItsOriginalNodeSettings() {
        var f = new Fixture();
        var source = preImageSource(Map.of("preImage", true));
        var versioned = SourceCaptureIdentity.versionedSharedChain(source.canonicalSharedChain(), NEW_HASH, null);
        var notes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, versioned), 1);
        var old = new Binding(source.id(), source.purpose(), CONNECTOR, "2.0", NEW_HASH, notes,
                SourceCaptureIdentity.sharedCapture(versioned), versioned);
        when(f.notes.origin(notes)).thenReturn(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, preImageRef(), source.settings(), source.nodeConfig()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(1, List.of(old), new Handoff(2, Phase.REQUESTED, List.of(), List.of()))));
        when(f.bindings.prepare(START, List.of(old))).thenReturn(
                state(1, List.of(old), new Handoff(2, Phase.PREPARED, List.of(old), List.of())));
        f.executions.prepare(START, List.of(source), CLAIM, ACTIVE);
        verify(f.bindings).prepare(START, List.of(old));
    }

    @Test
    void onlyTheExistingReaderKeepsItsExplicitCaptureUntilCleared() {
        var f = new Fixture();
        var source = preImageSource(Map.of("preImage", true));
        var old = shared(source, source.canonicalSharedChain(), NEW_HASH);
        when(f.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        when(f.notes.origin(old.notes())).thenReturn(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, preImageRef(), source.settings(), source.nodeConfig()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(1, List.of(old), new Handoff(2, Phase.REQUESTED, List.of(), List.of()))));
        when(f.bindings.prepare(START, List.of(old))).thenReturn(
                state(1, List.of(old), new Handoff(2, Phase.PREPARED, List.of(old), List.of())));
        f.executions.prepare(START, List.of(source), CLAIM, ACTIVE);
        verify(f.bindings).prepare(START, List.of(old));

        var fresh = new Fixture();
        when(fresh.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        when(fresh.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(0, List.of(), new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        prepareEmptySelection(fresh);
        fresh.executions.prepare(START, List.of(source), CLAIM, ACTIVE);
        verify(fresh.bindings).prepare(START, List.of(shared(source.subscription(), CHAIN, NEW_HASH)));
    }

    @Test
    void aFirstCaptureHasNoRetainedPreImageConflict() {
        var f = new Fixture();
        when(f.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(0, List.of(), new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        prepareEmptySelection(f);
        var source = preImageSource(Map.of());

        f.executions.prepare(START, List.of(source), CLAIM, ACTIVE);

        verify(f.bindings).prepare(START, List.of(shared(source, source.canonicalSharedChain(), NEW_HASH)));
        verify(f.consumers).forPipeline(SCOPE);
        org.mockito.Mockito.verifyNoMoreInteractions(f.consumers);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"mcn-requested,true", "mc-legacy,true", "mck-legacy,true", "mcn-requested,false",
            "upgraded,true", "upgraded,false", "edited-key,true", "unproved,true", "recalculated,true",
            "unbound-edited-key,true", "unbound-unproved,true", "unbound-upgraded,true",
            "partial-upgraded,false", "missing-upgraded,true", "abort-upgraded,true", "stop-upgraded,true", "default,true", "unbound-default,true",
            "implicit,true", "implicit,false"})
    void returningFromDirectKeepsTheRetainedReaderOnItsOwnChain(String chain, boolean sameVersion) {
        boolean abort = chain.startsWith("abort-");
        boolean stop = chain.startsWith("stop-");
        boolean partial = chain.startsWith("partial-");
        boolean missing = partial || chain.startsWith("missing-");
        boolean unbound = missing || abort || stop || chain.startsWith("unbound-");
        if (unbound) chain = chain.substring(chain.indexOf('-') + 1);
        var f = new Fixture();
        var requested = preImageSource(Map.of("preImage", true));
        var node = new PipelineConnectorExecutions.Node(requested.id(), requested.purpose(), CONNECTOR,
                requested.settings(), requested.canonicalSharedChain(), requested.nodeConfig(), "mck-legacy".equals(chain)
                ? chain : "mc-legacy", CHAIN, requested.id(), Set.of("orders"), CHAIN);
        var artifact = sameVersion ? preImageRef()
                : new ConnectorRef(List.of(), "unused", "2.0.11", null, preImageRef().spec(), OLD_HASH, false);
        var direct = privateBinding(node, artifact.contentHash());
        boolean edited = chain.equals("edited-key");
        boolean unproved = chain.equals("unproved");
        boolean inherited = chain.equals("default");
        boolean implicit = chain.equals("implicit");
        if (implicit) chain = CHAIN;
        var previous = inherited || implicit ? node.subscription() : node;
        boolean versioned = inherited || edited || unproved || chain.equals("upgraded");
        if (versioned || chain.equals("recalculated"))
            chain = SourceCaptureIdentity.versionedSharedChain(edited ? "mcn-original" : previous.canonicalSharedChain(), NEW_HASH,
                    versioned ? PipelineConnectorExecutions.discriminator(SCOPE, 1) : null);
        var retained = shared(previous, chain, NEW_HASH);
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var prepared = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS, chain,
                retained.captureId(), SourceCaptureIdentity.physical(CONNECTOR, node.settings()), UUID.randomUUID().toString());
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), previous.nodeConfig());
        var directOrigin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, artifact, node.settings(),
                implicit ? Map.of() : node.nodeConfig());
        when(f.notes.origin(direct.notes())).thenReturn(directOrigin);
        when(f.notes.origin(retained.notes())).thenReturn(chain.equals(node.legacySharedChain()) ? origin(node, NEW_HASH) : origin);
        when(f.connectors.resolveRetained(eq(f.notes), any(), any())).thenReturn(preImageRef());
        when(f.connectors.resolveRetained(f.notes, direct.notes(), directOrigin)).thenReturn(artifact);
        when(f.capture.read(scope, retained.captureId())).thenReturn(Optional.of(prepared));
        var member = f.member(chain);
        if (versioned && !unproved) {
            var saved = new io.tapstate.spi.store.SourceBindingIdentity("input", UUID.randomUUID().toString(), 1);
            member = new SrsConsumerMembership(member.context(), member.revision(), false, member.tables(), CLAIM, saved);
            when(f.consumers.findMembership(member.context().key())).thenReturn(Optional.of(member));
            when(f.consumers.find(member.context().key())).thenReturn(Optional.of(member));
            f.sourceIdentity = edited ? new io.tapstate.spi.store.SourceBindingIdentity("input", saved.incarnation(), 2) : saved;
        }
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        var request = new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of());
        if (missing) {
            f.directSources = Set.of(node.id());
            // A private note can still describe the original artifact after a direct upgrade.
            when(f.notes.originIfPresent(direct.notes())).thenReturn(Optional.of(origin));
        }
        if (unbound && !abort && !stop && !partial) {
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(0, List.of(), request)));
            when(f.bindings.seed(START, List.of(retained))).thenReturn(state(1, List.of(retained), request));
        } else {
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1,
                    List.of(unbound ? privateBinding(TARGET, OLD_HASH) : direct), request)));
        }
        prepareEmptySelection(f);
        if (abort || stop) {
            var sink = List.of(privateBinding(TARGET, OLD_HASH));
            when(f.bindings.prepare(eq(START), any())).thenAnswer(call -> {
                var preparedState = state(1, sink, new Handoff(START.intentRevision(), Phase.PREPARED,
                        call.getArgument(1), List.of()));
                when(f.bindings.load(SCOPE)).thenReturn(Optional.of(preparedState));
                return preparedState;
            });
            f.executions.prepare(START, List.of(node), CLAIM, ACTIVE);
            verify(f.bindings).prepare(START, List.of());
            if (stop) f.executions.stopped(STOPPED, CLAIM, ACTIVE);
            else f.executions.abandon(START, CLAIM, ACTIVE);
            verify(f.bindings).abort(SCOPE, START.intentRevision());
        } else if (edited || unproved || missing) {
            assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        var failure = PipelineFailures.of(SCOPE.pipelineId(), error);
                        assertThat(failure.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED.code());
                        assertThat(failure.params()).containsExactlyEntriesOf(Map.of("pipeline", SCOPE.pipelineId()));
                        var text = io.tapstate.messages.MessageCatalog.bundled().render(failure.code(), Map.copyOf(failure.params()));
                        assertThat(text.message()).contains(SCOPE.pipelineId(), "checkpoint");
                        assertThat(text.solution()).contains("original operation");
                    });
            verify(f.bindings, never()).seed(any(), any());
            verify(f.bindings, never()).prepare(any(), any());
        } else if (sameVersion) {
            f.executions.prepare(START, List.of(node), CLAIM, ACTIVE);
            verify(f.bindings).prepare(START, List.of(retained));
        } else {
            assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> {
                                assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                                assertThat(failure.args()).containsEntry("capture", retained.captureId());
                            });
            verify(f.bindings, never()).prepare(any(), any());
        }
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @Test
    void returningFromDirectNeverGuessesWhichReaderToResume() {
        var f = new Fixture();
        var node = preImageSource(Map.of("preImage", true));
        var direct = privateBinding(node, NEW_HASH);
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), node.nodeConfig());
        when(f.notes.origin(direct.notes())).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, direct.notes(), origin)).thenReturn(preImageRef());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(direct),
                new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        var first = f.member(node.canonicalSharedChain());
        var second = f.member(node.subscriptionChain());
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(first, second), List.of(first));
        prepareEmptySelection(f);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code())
                            .isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        }
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @Test
    void aRepeatedOptionCannotJoinAnotherPhysicalSourceWithTheSameKey() {
        var f = new Fixture();
        var source = new SourceResource("input", null, CONNECTOR, Map.of("database", "orders", "preImage", true),
                SourceMode.CDC, List.of(TableRef.literal("orders")), new Srs("orders", "3d", null, null, true), null);
        var other = new SourceResource("other", null, CONNECTOR, Map.of("database", "archive", "preImage", true),
                SourceMode.CDC, source.tables(), source.srs(), null);
        var reference = new SourceRef.Spec("input", true, Map.of("preImage", true));
        var pipeline = new PipelineResource("flow", null, List.of(reference), null, null, null, null, null);
        var resolution = SourceCaptureResolution.forSelectedTables(pipeline, reference, source, List.of("orders")).orElseThrow();
        var node = StoreBackedDagSource.captureConnectorNode(pipeline, reference, source, resolution, false);
        var chain = PipelineSourceConfig.chain(SourceRef.bare("other"), other);
        assertThat(node.subscription().canonicalSharedChain()).isEqualTo(chain);
        var capture = SourceCaptureIdentity.sharedCapture(chain);
        var existing = new CapturePreparation(PipelineConnectorExecutions.business(SCOPE), CapturePreparation.Mode.SHARED_SRS,
                chain, capture, SourceCaptureIdentity.physical(CONNECTOR, other.config()), UUID.randomUUID().toString());
        when(f.capture.read(existing.scope(), capture)).thenReturn(Optional.of(existing));
        when(f.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(
                ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), other.config(), Map.of())));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(0, List.of(), new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        prepareEmptySelection(f);
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.bindings, never()).prepare(any(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void firstSharedJoinRequiresProofOfTheCommittedDirectArtifact(boolean requested) {
        var f = new Fixture();
        var node = preImageSource(Map.of());
        retainPreFixCapture(f, node);
        when(f.connectors.resolve(CONNECTOR)).thenReturn(ref(OLD_HASH));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(privateBinding(TARGET, OLD_HASH)),
                requested ? new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()) : null)));
        prepareEmptySelection(f);
        f.directSources = Set.of(node.id());

        assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    var failure = PipelineFailures.of(SCOPE.pipelineId(), error);
                    assertThat(failure.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED.code());
                    assertThat(failure.params()).containsExactlyEntriesOf(Map.of("pipeline", SCOPE.pipelineId()));
                    var text = io.tapstate.messages.MessageCatalog.bundled().render(failure.code(), Map.copyOf(failure.params()));
                    assertThat(text.message()).contains(SCOPE.pipelineId(), "checkpoint");
                    assertThat(text.solution()).contains("original operation");
                });
        verify(f.connectors, never()).resolve(CONNECTOR);
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.bindings, never()).seed(any(), any());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,false", "false,false", "true,true", "false,true"})
    void firstDirectTransitionAfterFullRecoveryKeepsTheAttachedArtifact(boolean explicit, boolean partial) {
        var f = new Fixture(Duration.ofSeconds(30), true);
        var settings = Map.<String, Object>of("preImage", true);
        var source = new SourceResource(SOURCE.id(), null, CONNECTOR, settings, SourceMode.CDC,
                List.of(TableRef.literal("orders")), new Srs("orders", null, null, null, true), null);
        var directRef = new SourceRef.Spec(source.id(), false, explicit ? settings : Map.of());
        var pipeline = new PipelineResource("flow", null, List.of(directRef), null, null, null, null, null);
        var resolution = SourceCaptureResolution.forSelectedTables(pipeline, directRef, source, List.of("orders")).orElseThrow();
        var direct = StoreBackedDagSource.captureConnectorNode(pipeline, directRef, source, resolution, false);
        var normalized = direct.sharedCoordinates().subscription();
        var attached = shared(normalized, normalized.canonicalSharedChain(), NEW_HASH);
        var privateReader = privateBinding(direct, NEW_HASH);
        var business = PipelineConnectorExecutions.business(SCOPE);
        var preparation = new CapturePreparation(business, CapturePreparation.Mode.SHARED_SRS, attached.chainId(),
                attached.captureId(), SourceCaptureIdentity.physical(CONNECTOR, settings), UUID.randomUUID().toString());
        when(f.capture.read(business, attached.captureId())).thenReturn(Optional.of(preparation));
        var artifact = preImageRef();
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, artifact, settings, Map.of());
        var pin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, artifact, settings, explicit ? Map.of() : settings);
        when(f.notes.origin(attached.notes())).thenReturn(origin);
        when(f.notes.originIfPresent(attached.notes())).thenReturn(Optional.of(origin));
        when(f.notes.origin(privateReader.notes())).thenReturn(pin);
        when(f.notes.originIfPresent(privateReader.notes())).thenReturn(Optional.of(pin));
        when(f.notes.prepareOrigin(privateReader.notes(), pin)).thenReturn(pin);
        when(f.connectors.resolveRetained(eq(f.notes), any(), any())).thenReturn(artifact);
        when(f.connectors.resolve(CONNECTOR, NEW_HASH)).thenReturn(artifact);
        when(f.connectors.resolve(CONNECTOR)).thenReturn(ref(OLD_HASH));
        var member = f.member(attached.chainId());
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        var request = new Handoff(2, Phase.REQUESTED, List.of(), List.of());
        var initial = partial ? List.of(privateBinding(TARGET, OLD_HASH)) : List.<Binding>of();
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(partial ? 1 : 0, initial, request)));
        var effective = new java.util.concurrent.atomic.AtomicReference<>(initial);
        when(f.bindings.seed(eq(START), any())).thenAnswer(call -> {
            effective.set(call.getArgument(1));
            return state(1, effective.get(), request);
        });
        when(f.bindings.prepare(eq(START), any())).thenAnswer(call -> state(1, effective.get(),
                new Handoff(2, Phase.PREPARED, call.getArgument(1), List.of())));
        f.executions.prepare(START, List.of(direct), CLAIM, ACTIVE);
        if (partial) verify(f.bindings, never()).seed(any(), any());
        else verify(f.bindings).seed(START, List.of(attached));
        verify(f.bindings).prepare(START, List.of(privateReader));
        verify(f.notes).prepareOrigin(privateReader.notes(), pin);
        assertThat(f.executions.directOpening(SCOPE, privateReader, resolution, ACTIVE).config().nodeConfig())
                .isEqualTo(explicit ? Map.of() : settings);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, effective.get(),
                new Handoff(2, Phase.PREPARED, List.of(privateReader), List.of()))));
        f.executions.prepare(START, List.of(direct), CLAIM, ACTIVE);
        verify(f.notes, times(2)).prepareOrigin(privateReader.notes(), pin);
        var changed = ConnectorNoteOrigin.capturePipeline(CONNECTOR, artifact, settings, Map.of("preImage", false));
        when(f.notes.originIfPresent(privateReader.notes())).thenReturn(Optional.of(changed));
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(direct), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        verify(f.capture, never()).issueFirstCreate(any());
        verify(f.consumers, atLeastOnce()).forPipeline(SCOPE);
        verify(f.consumers, atLeastOnce()).findMembership(member.context().key());
        verify(f.consumers, atLeastOnce()).find(member.context().key());
        org.mockito.Mockito.verifyNoMoreInteractions(f.consumers);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "true,true,true", "true,true,false", "true,false,true", "true,false,false",
            "false,true,true", "false,true,false", "false,false,true", "false,false,false"})
    void switchingRoutesPreservesTheInheritedPreImage(boolean value, boolean explicitDirect, boolean returning) {
        var f = new Fixture();
        var settings = Map.<String, Object>of("preImage", value);
        var source = new SourceResource(SOURCE.id(), null, CONNECTOR, settings, SourceMode.CDC,
                List.of(TableRef.literal("orders")), new Srs("orders", null, null, null, true), null);
        var reference = new SourceRef.Spec(source.id(), true, explicitDirect ? Map.of() : settings);
        var pipeline = new PipelineResource("flow", null, List.of(reference), null, null, null, null, null);
        var resolution = SourceCaptureResolution.forSelectedTables(pipeline, reference, source, List.of("orders")).orElseThrow();
        var shared = StoreBackedDagSource.captureConnectorNode(pipeline, reference, source, resolution, false);
        var directRef = new SourceRef.Spec(source.id(), false, explicitDirect ? settings : Map.of());
        var direct = StoreBackedDagSource.captureConnectorNode(pipeline, directRef, source, resolution, false);
        var original = shared(shared.subscription(), shared.subscriptionChain(), NEW_HASH);
        var privateReader = privateBinding(direct, NEW_HASH);
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var preparation = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS, original.chainId(),
                original.captureId(), SourceCaptureIdentity.physical(CONNECTOR, settings), UUID.randomUUID().toString());
        when(f.capture.read(scope, original.captureId())).thenReturn(Optional.of(preparation));
        var artifact = preImageRef();
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, artifact, settings, Map.of());
        when(f.notes.origin(original.notes())).thenReturn(origin);
        when(f.notes.originIfPresent(original.notes())).thenReturn(Optional.of(origin));
        when(f.connectors.resolveRetained(eq(f.notes), any(), any())).thenReturn(artifact);
        when(f.connectors.resolve(CONNECTOR, NEW_HASH)).thenReturn(artifact);
        var directOrigin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, artifact, settings, direct.nodeConfig());
        when(f.notes.prepareOrigin(privateReader.notes(), directOrigin)).thenReturn(directOrigin);
        var request = new Handoff(2, Phase.REQUESTED, List.of(), List.of());
        prepareEmptySelection(f);
        if (returning) {
            var member = f.member(original.chainId());
            when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(original), request)));
            f.executions.prepare(START, List.of(direct), CLAIM, ACTIVE);
            verify(f.bindings).prepare(START, List.of(privateReader));
            verify(f.notes).prepareOrigin(privateReader.notes(), directOrigin);
        }
        when(f.notes.origin(privateReader.notes())).thenReturn(directOrigin);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(privateReader), request)));
        f.directSources = Set.of(direct.id());
        f.executions.prepare(START, List.of(shared), CLAIM, ACTIVE);
        verify(f.bindings).prepare(START, List.of(original));

        if (!returning) {
            var joined = f.member(original.chainId());
            when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(joined));
        }
        var back = new SourceRef.Spec(source.id(), false, reference.nodeConfig());
        var privateResolution = SourceCaptureResolution.forSelectedTables(pipeline, back, source, List.of("orders")).orElseThrow();
        var reopened = StoreBackedDagSource.captureConnectorNode(pipeline, back, source, privateResolution, false);
        when(f.notes.originIfPresent(privateReader.notes())).thenReturn(Optional.of(directOrigin));
        var next = intent(SCOPE, 3, PipelineState.RUNNING);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(2, List.of(original),
                new Handoff(3, Phase.REQUESTED, List.of(), List.of()))));
        when(f.bindings.prepare(eq(next), any())).thenAnswer(call -> state(2, List.of(original),
                new Handoff(3, Phase.PREPARED, call.getArgument(1), List.of())));
        f.directSources = Set.of();
        f.executions.prepare(next, List.of(reopened), CLAIM, ACTIVE);
        verify(f.bindings).prepare(next, List.of(privateReader));
        verify(f.notes, times(returning ? 2 : 1)).prepareOrigin(privateReader.notes(), directOrigin);
        var opening = f.executions.directOpening(SCOPE, privateReader, privateResolution, ACTIVE);
        assertThat(opening.chainId()).isEqualTo(privateResolution.chainId());
        assertThat(opening.config().directCoordinate()).isEqualTo(privateResolution.config().directCoordinate());
        var config = opening.config().at(new PipelineNode(SCOPE.pipelineId(), source.id()));
        var fixed = ConfiguredCaptureRun.prepareBound(new ExecutionFence(SCOPE, CLAIM), config, f.notes,
                f.connectors, ACTIVE, privateReader, null, false);
        assertThat(fixed.primary()).isEqualTo(privateReader.notes());
        assertThat(fixed.artifactHash()).isEqualTo(NEW_HASH);
        assertThat(ConnectorNoteOrigin.matches(directOrigin, config.connectorId(), fixed.artifactHash(),
                config.settings(), config.nodeConfig())).isTrue();
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(3, List.of(privateReader), null)));
        f.executions.stopped(new ExecutionFence(SCOPE, CLAIM), List.of(reopened), Map.of(), ACTIVE);
        var retry = intent(SCOPE, 4, PipelineState.RUNNING);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(3, List.of(privateReader),
                new Handoff(4, Phase.REQUESTED, List.of(), List.of()))));
        when(f.bindings.prepare(eq(retry), any())).thenAnswer(call -> state(3, List.of(privateReader),
                new Handoff(4, Phase.PREPARED, call.getArgument(1), List.of())));
        f.executions.prepare(retry, List.of(reopened), CLAIM, ACTIVE);
        verify(f.bindings).prepare(retry, List.of(privateReader));
        var upgraded = new ConnectorRef(List.of(), "unused", "3.0", null, artifact.spec(), OLD_HASH, false);
        when(f.connectors.resolve(CONNECTOR)).thenReturn(upgraded);
        when(f.connectors.artifactVersion(CONNECTOR, OLD_HASH)).thenReturn(Optional.of("3.0"));
        var token = new RequiredNoteScope(RequiredNoteOwner.forArtifact(1, new PipelineNode("flow", reopened.id()),
                reopened.purpose(), SCOPE.stateGeneration(), OLD_HASH, 5), 1);
        var advanced = new Binding(reopened.id(), reopened.purpose(), CONNECTOR, "3.0", OLD_HASH, token, null, null);
        var carried = ConnectorNoteOrigin.capturePipeline(CONNECTOR, upgraded, settings, direct.nodeConfig());
        when(f.notes.prepareArtifactBinding(token.owner(), carried, privateReader.notes())).thenReturn(token);
        var upgrade = intent(SCOPE, 5, PipelineState.RUNNING);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(4, List.of(privateReader),
                new Handoff(5, Phase.REQUESTED, List.of(), List.of()))));
        when(f.bindings.prepare(eq(upgrade), any())).thenAnswer(call -> state(4, List.of(privateReader),
                new Handoff(5, Phase.PREPARED, call.getArgument(1), List.of())));
        Runnable attempt = () -> f.executions.prepare(upgrade, List.of(reopened), CLAIM, ACTIVE);
        when(f.connectors.resolve(CONNECTOR, OLD_HASH)).thenReturn(upgraded);
        assertThatThrownBy(attempt::run).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        f.directSources = Set.of(reopened.id());
        var unsupported = new ConnectorRef(List.of(), "unused", "3.0", null,
                artifact.spec().replace("boolean", "string"), OLD_HASH, false);
        when(f.connectors.resolve(CONNECTOR, OLD_HASH)).thenReturn(unsupported);
        assertThatThrownBy(attempt::run).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        verify(f.notes, never()).prepareArtifactBinding(any(), any(), any());
        when(f.connectors.resolve(CONNECTOR, OLD_HASH)).thenReturn(upgraded);
        attempt.run();
        verify(f.notes).prepareArtifactBinding(token.owner(), carried, privateReader.notes());
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(carried));
        var resumed = f.executions.directOpening(SCOPE, advanced, privateResolution, ACTIVE);
        assertThat(resumed.config().directCoordinate()).isEqualTo(config.directCoordinate());
        assertThat(resumed.config().nodeConfig()).isEqualTo(direct.nodeConfig());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"undeclared", "changed", "extra", "old-effective"})
    void returningFromDirectDoesNotAssumeMatchingDefaults(String change) {
        var f = new Fixture();
        var node = preImageSource(Map.of());
        var direct = privateBinding(node, NEW_HASH);
        var artifact = change.equals("undeclared") ? ref(NEW_HASH) : preImageRef();
        var options = switch (change) {
            case "changed" -> Map.<String, Object>of("preImage", false);
            case "extra" -> Map.<String, Object>of("preImage", true, "other", true);
            default -> Map.<String, Object>of("preImage", true);
        };
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR,
                change.equals("old-effective") ? ref(NEW_HASH) : artifact, node.settings(), options);
        when(f.notes.origin(direct.notes())).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, direct.notes(), origin)).thenReturn(artifact);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(direct),
                new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));

        assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"absent", "version", "extra"})
    void aPrivateOpeningRequiresTheOriginalNoteAndSharedReader(String change) {
        var f = new Fixture();
        var settings = Map.<String, Object>of("preImage", true);
        var source = new SourceResource(SOURCE.id(), null, CONNECTOR, settings, SourceMode.CDC,
                List.of(TableRef.literal("orders")), new Srs("orders", null, null, null, true), null);
        var ref = new SourceRef.Spec(source.id(), false, Map.of());
        var pipeline = new PipelineResource("flow", null, List.of(ref), null, null, null, null, null);
        var selected = SourceCaptureResolution.forSelectedTables(pipeline, ref, source, List.of("orders")).orElseThrow();
        var node = StoreBackedDagSource.captureConnectorNode(pipeline, ref, source, selected, false);
        var binding = privateBinding(node, NEW_HASH);
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, change.equals("version") ? ref(OLD_HASH) : preImageRef(),
                settings, change.equals("extra") ? Map.of("preImage", true, "other", true) : settings);
        if (!change.equals("absent")) {
            var member = f.member(CHAIN);
            when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        }
        when(f.notes.originIfPresent(binding.notes())).thenReturn(Optional.of(origin));
        when(f.connectors.resolve(CONNECTOR, NEW_HASH)).thenReturn(preImageRef());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(binding),
                new Handoff(2, Phase.REQUESTED, List.of(), List.of()))));
        prepareEmptySelection(f);

        assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        assertThat(f.executions.directOpening(SCOPE, binding, selected, ACTIVE)).isSameAs(selected);
        verify(f.notes, never()).prepareOrigin(any(), any());
    }

    @Test
    void enteringSharedModeChecksTheEffectivePreImageOfTheRetainedLog() {
        var f = new Fixture();
        var source = preImageSource(Map.of("preImage", true));
        var preparation = retainPreFixCapture(f, source);
        var old = privateBinding(source, OLD_HASH);
        var retained = new ConnectorRef(List.of(), "unused", "2.0.11", null, preImageRef().spec(), OLD_HASH, false);
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, retained, source.settings(), source.nodeConfig());
        when(f.notes.origin(old.notes())).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, old.notes(), origin)).thenReturn(retained);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(old),
                new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        when(f.consumers.attached(CHAIN)).thenReturn(new io.tapstate.spi.store.SrsConsumerTopology(
                preparation.scope(), CHAIN, 1, List.of()));
        prepareEmptySelection(f);
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(source), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> {
                            assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                            assertThat(failure.args()).isEqualTo(Map.of("source", source.sourceResourceId(),
                                    "capture", preparation.captureId(), "pipelines", SCOPE.pipelineId()));
                            var rendered = io.tapstate.messages.MessageCatalog.bundled().render(
                                    failure.code().code(), failure.args(), java.util.Locale.ENGLISH);
                            assertThat(rendered.message()).contains(source.sourceResourceId(), preparation.captureId(), SCOPE.pipelineId());
                            assertThat(rendered.solution()).contains("srs: false", "Source");
                        });
        f.executions.abandon(START, CLAIM, ACTIVE);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(old), null)));
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(source), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(
                ConnectorNoteOrigin.capturePipeline(CONNECTOR, retained, source.settings(), Map.of())));
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(source), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        verify(f.capture, never()).issueFirstCreate(any());
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @Test
    void addingRepeatedPreImageRequiresSupportFromTheRetainedConnector() {
        var f = new Fixture();
        var original = preImageSource(Map.of());
        var old = shared(original, CHAIN, OLD_HASH);
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, ref(OLD_HASH), original.settings(), Map.of());
        when(f.notes.origin(old.notes())).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, old.notes(), origin)).thenReturn(ref(OLD_HASH));
        when(f.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(old),
                new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        prepareEmptySelection(f);
        var edited = preImageSource(Map.of("preImage", true));
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(edited), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.bindings).abort(SCOPE, START.intentRevision());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(old), null)));
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(edited), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.bindings, never()).prepare(any(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void anUnboundReaderCannotLeaveItsOriginalAuthoredChain(boolean editKey) {
        var f = new Fixture();
        var settings = Map.<String, Object>of("preImage", true);
        var previous = SourceCaptureIdentity.pipelineShared(CONNECTOR, settings, null, settings);
        var resource = new SourceResource("input", null, CONNECTOR, settings, SourceMode.CDC,
                List.of(TableRef.literal("orders")), new Srs(editKey ? "edited" : null, "3d", null, null, true), null);
        var reference = new SourceRef.Spec("input", true, editKey ? settings : Map.of());
        var pipeline = new PipelineResource("flow", null, List.of(reference), null, null, null, null, null);
        var resolution = SourceCaptureResolution.forSelectedTables(pipeline, reference, resource, List.of("orders")).orElseThrow();
        var node = StoreBackedDagSource.captureConnectorNode(pipeline, reference, resource, resolution, false);
        var member = f.member(node.id(), previous);
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        when(f.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(0, List.of(),
                new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        prepareEmptySelection(f);
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"original", "versioned", "handoff", "partial", "default"})
    void stoppedInspectionUsesTheAttachedAuthoredChainWithoutRunBindings(String route) {
        var f = new Fixture();
        var node = preImageSource(Map.of("preImage", true));
        var previous = route.equals("default") ? node.subscription() : node;
        boolean handoff = route.equals("default") || route.equals("handoff") || route.equals("partial");
        var chain = route.equals("original") ? node.canonicalSharedChain()
                : SourceCaptureIdentity.versionedSharedChain(previous.canonicalSharedChain(), NEW_HASH,
                        handoff ? PipelineConnectorExecutions.discriminator(SCOPE, 1) : null);
        if (handoff) {
            var business = PipelineConnectorExecutions.business(SCOPE);
            String capture = SourceCaptureIdentity.sharedCapture(chain);
            var preparation = new CapturePreparation(business, CapturePreparation.Mode.SHARED_SRS,
                    chain, capture, SourceCaptureIdentity.physical(CONNECTOR, node.settings()), UUID.randomUUID().toString());
            when(f.capture.read(business, capture)).thenReturn(Optional.of(preparation));
            f.sourceIdentity = new io.tapstate.spi.store.SourceBindingIdentity("input", UUID.randomUUID().toString(), 1);
            var member = new SrsConsumerMembership(f.member(chain).context(), 4, false, Set.of("orders"), CLAIM, f.sourceIdentity);
            when(f.consumers.findMembership(member.context().key())).thenReturn(Optional.of(member));
            when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
            if (route.equals("partial"))
                when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(2, List.of(privateBinding(TARGET, OLD_HASH)), null)));
        }
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
        when(f.notes.origin(token)).thenReturn(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, preImageRef(), node.settings(), previous.nodeConfig()));
        when(f.connectors.resolve(CONNECTOR, NEW_HASH)).thenReturn(preImageRef());
        var pinned = f.executions.stopped(new ExecutionFence(SCOPE, CLAIM), List.of(node),
                Map.of(node.id(), chain), ACTIVE);
        assertThat(pinned.source(node.id()).contentHash()).isEqualTo(NEW_HASH);
        pinned.requireCurrent().run();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,true", "false,true", "false,false"})
    void versionedRecoveryKeepsTheSameMemberAcrossRestarts(boolean repeated, boolean explicit) {
        var f = new Fixture(Duration.ofSeconds(30), true);
        var node = preImageSource(repeated ? Map.of("preImage", true) : Map.of());
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var versioned = SourceCaptureIdentity.versionedSharedChain(node.canonicalSharedChain(), NEW_HASH, null);
        var bound = shared(node, versioned, NEW_HASH);
        var previous = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS,
                versioned, bound.captureId(), SourceCaptureIdentity.physical(CONNECTOR, node.settings()), UUID.randomUUID().toString());
        var privateScope = new RequiredNoteScope(node.privateOwner(SCOPE), 1);
        var required = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), node.nodeConfig());
        when(f.notes.originIfPresent(privateScope)).thenReturn(Optional.of(required));
        when(f.notes.origin(privateScope)).thenReturn(required);
        when(f.notes.origin(bound.notes())).thenReturn(required);
        when(f.connectors.resolveRetained(eq(f.notes), any(), eq(required))).thenReturn(preImageRef());
        when(f.connectors.resolve(CONNECTOR)).thenReturn(ref(OLD_HASH));
        when(f.capture.read(scope, previous.captureId())).thenReturn(Optional.of(previous));
        when(f.capture.inspectSharedOrigin(scope, node.id(), "source-hash", SCOPE.pipelineId(), "pipeline-hash"))
                .thenReturn(Optional.of(origin(node, NEW_HASH)));
        var reader = f.member(node.id(), versioned);
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(reader));
        if (explicit) {
            var request = new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of());
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(0, List.of(), request)));
            when(f.bindings.seed(START, List.of(bound))).thenReturn(state(1, List.of(bound), request));
            prepareEmptySelection(f);
            f.executions.prepare(START, List.of(node), CLAIM, ACTIVE);
            verify(f.bindings).prepare(START, List.of(bound));
        } else {
            assertThat(f.executions.recoveryBinding(SCOPE, node, "source-hash", "pipeline-hash", ACTIVE)).isEqualTo(bound);
        }
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void legacyReplacementHasTheSameUsageAndStoppedIdentity(boolean keyed, boolean repeated) {
        var f = new Fixture();
        var settings = Map.<String,Object>of("preImage", true);
        var resource = new SourceResource("input", null, CONNECTOR, settings, SourceMode.CDC,
                List.of(TableRef.literal("orders")), new Srs(keyed ? "orders" : null, "3d", null, null, true), null);
        var reference = new SourceRef.Spec("input", true, repeated ? settings : Map.of());
        var pipeline = new PipelineResource("flow", null, List.of(reference), null, null, null, null, null);
        var resolution = SourceCaptureResolution.forSelectedTables(pipeline, reference, resource, List.of("orders")).orElseThrow();
        var node = StoreBackedDagSource.captureConnectorNode(pipeline, reference, resource, resolution, false);
        var chain = PipelineSourceConfig.directCoordinate(reference, resource);
        var capture = SourceCaptureIdentity.sharedCapture(chain);
        var recovery = new CapturePreparation(PipelineConnectorExecutions.business(SCOPE), CapturePreparation.Mode.SHARED_SRS,
                "srs-recovery-" + "c".repeat(64), capture, SourceCaptureIdentity.physical(CONNECTOR, settings),
                UUID.randomUUID().toString(), chain, UUID.randomUUID().toString());
        when(f.capture.read(recovery.scope(), capture)).thenReturn(Optional.of(recovery));
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
        var origin = ConnectorNoteOrigin.capture(CONNECTOR, OLD_HASH, settings);
        when(f.notes.origin(token)).thenReturn(origin);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(origin));
        when(f.connectors.resolve(CONNECTOR, OLD_HASH)).thenReturn(ref(OLD_HASH));
        var sink = privateBinding(TARGET, NEW_HASH);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(2, List.of(sink), null)));
        assertThat(f.executions.replacementVersions(state(2, List.of(sink), null), ACTIVE)).isEmpty();
        f.publishedReplacement(node.id(), recovery);
        var joining = new Handoff(2, Phase.PREPARED, List.of(sink), List.of());
        var preparing = state(1, List.of(sink), joining);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(preparing));
        when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(preparing));
        when(f.bindings.loadAll()).thenReturn(Map.of(pipeline.id(), preparing));
        var usage = new PipelineConnectorUsage(f.intents, mock(io.tapstate.spi.store.PipelineDraftStore.class),
                ACTIVE, f.executions);
        var peer = new PipelineConnectorUsage(f.intents, mock(io.tapstate.spi.store.PipelineDraftStore.class),
                ACTIVE, new PipelineConnectorExecutions(f.intents, f.capture, f.notes, f.srs, f.connectors,
                        ignored -> false, Duration.ofSeconds(30)));
        var current = f.consumers.forPipeline(SCOPE).getFirst();
        f.executions.joinedShared(SCOPE, 2, capture, null, current);
        assertThat(usage.forPipeline(pipeline.id())).extracting(version -> version.purpose()).containsExactly(PipelineNode.Purpose.SYNC);
        assertThat(usage.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
        assertThat(peer.forPipeline(pipeline.id())).extracting(version -> version.purpose()).containsExactly(PipelineNode.Purpose.SYNC);
        assertThat(peer.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
        var aborted = state(1, List.of(sink), null);
        when(f.intents.load(SCOPE.pipelineId())).thenReturn(Optional.of(START));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(aborted));
        when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(aborted));
        when(f.bindings.loadAll()).thenReturn(Map.of(pipeline.id(), aborted));
        assertThat(peer.forPipeline(pipeline.id())).extracting(version -> version.purpose()).containsExactly(PipelineNode.Purpose.SYNC);
        assertThat(peer.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
        f.executions.abandon(START, CLAIM, ACTIVE);
        verify(f.consumers).detach(current.context(), current.revision(), CLAIM);
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of());
        assertThat(usage.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
        assertThat(peer.forPipeline(pipeline.id())).extracting(version -> version.purpose()).containsExactly(PipelineNode.Purpose.SYNC);
        assertThat(peer.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
        f.publishedReplacement(node.id(), recovery);
        f.executions.joinedShared(SCOPE, 2, capture, null, current);
        var committed = state(2, List.of(sink), new Handoff(2, Phase.PUBLISHED, List.of(sink), List.of(sink)));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(preparing));
        when(f.bindings.publish(START)).thenReturn(committed);
        f.executions.publish(START, List.of(node), CLAIM, ACTIVE);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(2, List.of(sink), null)));
        when(f.bindings.loadAll()).thenReturn(Map.of(pipeline.id(), committed));
        assertThat(usage.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(committed));
        assertThat(peer.forPipeline(pipeline.id())).extracting(version -> version.purpose())
                .containsExactlyInAnyOrder(PipelineNode.Purpose.SYNC, PipelineNode.Purpose.CAPTURE);
        assertThat(peer.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        var retry = state(2, List.of(sink), new Handoff(3, Phase.PREPARED, List.of(sink), List.of()));
        when(f.bindings.loadAll()).thenReturn(Map.of(pipeline.id(), retry));
        var progress = mock(io.tapstate.spi.store.SrsConsumerProgress.class);
        when(progress.context()).thenReturn(current.context());
        when(progress.membershipRevision()).thenReturn(current.revision());
        when(progress.writerRun()).thenReturn(mock(io.tapstate.spi.store.SrsConsumerWriterRun.class));
        when(f.consumers.progress(current.context())).thenReturn(Optional.of(progress));
        assertThat(peer.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        when(f.bindings.loadAll()).thenReturn(Map.of(pipeline.id(), aborted));
        when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(aborted));
        assertThat(peer.forPipeline(pipeline.id())).extracting(version -> version.purpose())
                .containsExactlyInAnyOrder(PipelineNode.Purpose.SYNC, PipelineNode.Purpose.CAPTURE);
        assertThat(peer.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        var direct = privateBinding(node, NEW_HASH);
        var pending = new Handoff(3, Phase.PREPARED, List.of(direct, sink), List.of());
        var published = new Handoff(3, Phase.PUBLISHED, List.of(direct, sink), List.of(sink));
        var switching = state(2, List.of(sink), pending);
        when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(switching));
        when(f.bindings.loadAll()).thenReturn(Map.of(pipeline.id(), switching));
        when(progress.writerRun()).thenReturn(null);
        var observed = peer.forPipeline(pipeline.id());
        assertThat(peer.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).as("reported %s", observed).isZero();
        assertThat(observed).extracting(version -> version.purpose()).containsExactly(PipelineNode.Purpose.SYNC);
        when(progress.writerRun()).thenReturn(mock(io.tapstate.spi.store.SrsConsumerWriterRun.class));
        assertThat(f.executions.replacementVersions(switching, ACTIVE))
                .extracting(version -> version.chainId()).containsExactly(recovery.chainId());
        assertThat(peer.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        assertThat(f.executions.replacementVersions(state(3, List.of(direct, sink), published), ACTIVE)).isEmpty();
        var partial = state(3, List.of(sink), null);
        when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(partial));
        when(f.bindings.loadAll()).thenReturn(Map.of(pipeline.id(), partial));
        f.directSources = Set.of(node.id());
        assertThat(usage.forPipeline(pipeline.id())).extracting(version -> version.purpose())
                .containsExactly(PipelineNode.Purpose.SYNC);
        assertThat(usage.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
        f.directSources = Set.of("other");
        assertThat(usage.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        var stopped = f.executions.stopped(new ExecutionFence(SCOPE, CLAIM), List.of(node),
                Map.of("input", recovery.chainId()), ACTIVE);
        assertThat(stopped.source("input").contentHash()).isEqualTo(OLD_HASH);
        assertThat(f.executions.replacementVersions(state(2, List.of(sink), null), ACTIVE)).singleElement().satisfies(version -> {
            assertThat(version.sha256()).isEqualTo(OLD_HASH);
            assertThat(version.chainId()).isEqualTo(recovery.chainId());
        });
    }

    @Test
    void recoveredUsageRequiresAWriterOnTheOriginalMembership() {
        var f = new Fixture(Duration.ofSeconds(30), true);
        when(f.intents.pipelineIds()).thenReturn(List.of(SCOPE.pipelineId()));
        when(f.intents.load(SCOPE.pipelineId())).thenReturn(Optional.of(START));
        var chain = "mcp-" + "a".repeat(64);
        var capture = SourceCaptureIdentity.sharedCapture(chain);
        var preparation = new CapturePreparation(PipelineConnectorExecutions.business(SCOPE),
                CapturePreparation.Mode.SHARED_SRS, chain, capture, SourceCaptureIdentity.physical(CONNECTOR, Map.of()), UUID.randomUUID().toString());
        when(f.capture.read(preparation.scope(), capture)).thenReturn(Optional.of(preparation));
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(ConnectorNoteOrigin.capture(CONNECTOR, OLD_HASH, Map.of())));
        f.publishedReplacement(SOURCE.id(), preparation);
        var query = new PipelineConnectorUsage(f.intents, mock(io.tapstate.spi.store.PipelineDraftStore.class),
                ACTIVE, f.executions);
        assertThat(query.forPipeline(SCOPE.pipelineId())).isEmpty();
        var member = f.consumers.forPipeline(SCOPE).getFirst();
        var progress = mock(io.tapstate.spi.store.SrsConsumerProgress.class);
        when(progress.context()).thenReturn(member.context());
        when(progress.membershipRevision()).thenReturn(member.revision());
        when(f.consumers.progress(member.context())).thenReturn(Optional.of(progress));
        assertThat(query.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
        when(progress.writerRun()).thenReturn(mock(io.tapstate.spi.store.SrsConsumerWriterRun.class));
        assertThat(query.forPipeline(SCOPE.pipelineId())).extracting(version -> version.captureId()).containsExactly(capture);
        assertThat(query.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        for (var roster : List.of(state(0, List.of(), new Handoff(2, Phase.REQUESTED, List.of(), List.of())),
                state(0, List.of(), null))) {
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(roster));
            when(f.bindings.loadCurrent(SCOPE.pipelineId())).thenReturn(Optional.of(roster));
            when(f.bindings.loadAll()).thenReturn(Map.of(SCOPE.pipelineId(), roster));
            assertThat(query.forPipeline(SCOPE.pipelineId())).extracting(version -> version.captureId()).containsExactly(capture);
            assertThat(query.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        }
        var candidate = shared(SOURCE, chain, OLD_HASH);
        var preparing = state(0, List.of(), new Handoff(2, Phase.PREPARED, List.of(candidate), List.of()));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(preparing));
        when(f.bindings.loadCurrent(SCOPE.pipelineId())).thenReturn(Optional.of(preparing));
        when(f.bindings.loadAll()).thenReturn(Map.of(SCOPE.pipelineId(), preparing));
        assertThat(query.forPipeline(SCOPE.pipelineId())).isEmpty();
        assertThat(query.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
        var effective = state(2, List.of(candidate), null);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(effective));
        when(f.bindings.loadCurrent(SCOPE.pipelineId())).thenReturn(Optional.of(effective));
        when(f.bindings.loadAll()).thenReturn(Map.of(SCOPE.pipelineId(), effective));
        assertThat(query.forPipeline(SCOPE.pipelineId())).extracting(version -> version.captureId()).containsExactly(capture);
        assertThat(query.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
        when(f.bindings.loadCurrent(SCOPE.pipelineId())).thenReturn(Optional.empty());
        when(f.bindings.load(SCOPE)).thenReturn(Optional.empty());
        when(progress.membershipRevision()).thenReturn(member.revision() - 1);
        assertThat(query.forPipeline(SCOPE.pipelineId())).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aPublishedLegacyReaderRestartsWithItsOriginalSingleMap(boolean keyed) {
        var f = new Fixture();
        var settings = Map.<String, Object>of("preImage", true);
        var resource = new SourceResource("input", null, CONNECTOR, settings, SourceMode.CDC,
                List.of(TableRef.literal("orders")), new Srs(keyed ? "orders" : null, "3d", null, null, true), null);
        var reference = new SourceRef.Spec("input", true, settings);
        var pipeline = new PipelineResource("flow", null, List.of(reference), null, null, null, null, null);
        var resolution = SourceCaptureResolution.forSelectedTables(pipeline, reference, resource, List.of("orders")).orElseThrow();
        var node = StoreBackedDagSource.captureConnectorNode(pipeline, reference, resource, resolution, false);
        var binding = shared(node, node.legacySharedChain(), OLD_HASH);
        var origin = origin(node, OLD_HASH);
        when(f.notes.origin(binding.notes())).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, binding.notes(), origin)).thenReturn(ref(OLD_HASH));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(binding),
                new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        prepareEmptySelection(f);
        f.executions.prepare(START, List.of(node), CLAIM, ACTIVE);
        verify(f.bindings).prepare(START, List.of(binding));
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var previous = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS,
                binding.chainId(), binding.captureId(), SourceCaptureIdentity.physical(CONNECTOR, settings), UUID.randomUUID().toString());
        when(f.capture.read(scope, binding.captureId())).thenReturn(Optional.of(previous));
        var member = f.member(node.id(), binding.chainId());
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        var pin = new RequiredNoteScope(node.privateOwner(SCOPE), 1);
        when(f.notes.origin(pin)).thenReturn(origin);
        assertThat(f.executions.recoveryBinding(SCOPE, node, "source-hash", "pipeline-hash", ACTIVE)).isEqualTo(binding);
        when(f.notes.origin(pin)).thenReturn(origin(node, NEW_HASH));
        assertThatThrownBy(() -> f.executions.recoveryBinding(SCOPE, node, "source-hash", "pipeline-hash", ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.consumers, never()).detach(any(), anyLong(), any());
        org.mockito.Mockito.verifyNoMoreInteractions(org.mockito.Mockito.ignoreStubs(f.consumers));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void anUnboundVersionedReaderChecksRepeatedSettingsAgainstItsRetainedConnector(boolean proven) {
        var f = new Fixture();
        var original = preImageSource(Map.of());
        var chain = SourceCaptureIdentity.versionedSharedChain(CHAIN, OLD_HASH, proven ? null : "handoff");
        var binding = shared(original, chain, OLD_HASH);
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var previous = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS,
                chain, binding.captureId(), SourceCaptureIdentity.physical(CONNECTOR, original.settings()), UUID.randomUUID().toString());
        when(f.capture.read(scope, binding.captureId())).thenReturn(Optional.of(previous));
        var member = f.member(original.id(), chain);
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, ref(OLD_HASH), original.settings(), Map.of());
        when(f.notes.origin(binding.notes())).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, binding.notes(), origin)).thenReturn(ref(OLD_HASH));
        when(f.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        var edited = preImageSource(Map.of("preImage", true));
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(edited), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(proven
                                ? IoError.SHARED_CAPTURE_SETTINGS_CONFLICT : IoError.PIPELINE_STATE_REBUILD_REQUIRED));
        verify(f.bindings, never()).prepare(any(), any());
        verify(f.consumers, never()).detach(any(), anyLong(), any());
        org.mockito.Mockito.verifyNoMoreInteractions(org.mockito.Mockito.ignoreStubs(f.consumers));
    }

    @Test
    void recoveredSourceKeepsItsPhysicalRingAndCanonicalNotesOutsideTheHandoff() {
        var f = new Fixture();
        var node = preImageSource(Map.of("preImage", true));
        var original = retainPreFixCapture(f, node);
        var replacement = new CapturePreparation(original.scope(), CapturePreparation.Mode.SHARED_SRS,
                "srs-recovery-" + "c".repeat(64), original.captureId(), original.sourceIdentityHash(),
                UUID.randomUUID().toString(), CHAIN, UUID.randomUUID().toString());
        when(f.capture.read(original.scope(), original.captureId())).thenReturn(Optional.of(replacement));
        var owner = PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN);
        var token = new RequiredNoteScope(owner, 1);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(
                ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), Map.of())));
        prepareEmptySelection(f);
        f.executions.prepare(START, List.of(node), CLAIM, ACTIVE);
        verify(f.bindings).prepare(START, List.of());
        var output = privateBinding(TARGET, OLD_HASH);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(START.intentRevision(), List.of(output), null)));
        when(f.notes.origin(token)).thenReturn(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, preImageRef(), node.settings(), Map.of()));
        when(f.notes.origin(output.notes())).thenReturn(origin(TARGET, OLD_HASH));
        when(f.connectors.resolve(CONNECTOR, NEW_HASH)).thenReturn(preImageRef());
        when(f.connectors.resolve(CONNECTOR, OLD_HASH)).thenReturn(ref(OLD_HASH));
        var fence = new ExecutionFence(SCOPE, CLAIM);
        var nodes = List.of(node, TARGET);
        f.member(node.id(), replacement.chainId());
        var stopped = f.executions.stopped(fence, nodes, Map.of(node.id(), replacement.chainId()), ACTIVE);
        assertThat(stopped.source(node.id()).contentHash()).isEqualTo(NEW_HASH);
        assertThat(stopped.target(TARGET.id()).contentHash()).isEqualTo(OLD_HASH);
        var roster = new PipelineConnectorExecutions.Selection(2, List.of(output), List.of());
        assertThat(stopped.matches(roster, node, replacement.chainId())).isTrue();
        assertThat(stopped.matches(roster, node, original.chainId())).isFalse();
        assertThat(stopped.matches(roster, TARGET, null)).isTrue();
        stopped.requireCurrent().run();
        verify(f.notes, never()).open(PipelineConnectorExecutions.chainOwner(SCOPE, replacement.chainId()));
        when(f.capture.read(original.scope(), original.captureId())).thenReturn(Optional.of(original));
        assertThatThrownBy(stopped.requireCurrent()::run).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> f.executions.stopped(fence, nodes, Map.of(node.id(), replacement.chainId()), ACTIVE))
                .isInstanceOf(TapstateException.class);
    }

    @Test
    void recoveryKeepsTheExistingAuthoredMemberBeforeCheckingTheSourceDefault() {
        var f = new Fixture();
        var node = preImageSource(Map.of("preImage", true));
        var required = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), node.nodeConfig());
        var inherited = ConnectorNoteOrigin.capturePipeline(CONNECTOR, preImageRef(), node.settings(), Map.of());
        var privateNotes = new RequiredNoteScope(node.privateOwner(SCOPE), 1);
        when(f.notes.origin(privateNotes)).thenReturn(required);
        var scope = PipelineConnectorExecutions.business(SCOPE);
        when(f.capture.inspectSharedOrigin(scope, node.id(), "source-hash", SCOPE.pipelineId(), "pipeline-hash"))
                .thenReturn(Optional.of(inherited));
        var chain = node.canonicalSharedChain();
        var retained = shared(node, chain, NEW_HASH);
        var old = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS,
                chain, retained.captureId(), SourceCaptureIdentity.physical(CONNECTOR, node.settings()), UUID.randomUUID().toString());
        when(f.capture.read(scope, old.captureId())).thenReturn(Optional.of(old));
        when(f.notes.origin(retained.notes())).thenReturn(required);
        when(f.connectors.resolveRetained(f.notes, privateNotes, required)).thenReturn(preImageRef());
        when(f.connectors.resolveRetained(f.notes, retained.notes(), required)).thenReturn(preImageRef());
        var member = f.member(node.id(), chain);
        when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
        assertThat(f.executions.recoveryBinding(SCOPE, node, "source-hash", "pipeline-hash", ACTIVE)).isEqualTo(retained);
        when(f.notes.origin(privateNotes)).thenReturn(inherited);
        assertThat(f.executions.recoveryBinding(SCOPE, node, "source-hash", "pipeline-hash", ACTIVE)).isEqualTo(retained);
        when(f.notes.origin(privateNotes)).thenReturn(ConnectorNoteOrigin.capturePipeline(
                CONNECTOR, ref(OLD_HASH), node.settings(), Map.of()));
        assertThatThrownBy(() -> f.executions.recoveryBinding(SCOPE, node, "source-hash", "pipeline-hash", ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @Test
    void aRetryWithOnlyASinkBindingMustValidateThePublishedReplacement() {
        var f = new Fixture();
        var node = preImageSource(Map.of("preImage", true));
        var original = retainPreFixCapture(f, node);
        var replacement = new CapturePreparation(original.scope(), original.mode(),
                "srs-recovery-" + "c".repeat(64), original.captureId(), original.sourceIdentityHash(),
                UUID.randomUUID().toString(), CHAIN, UUID.randomUUID().toString());
        when(f.capture.read(original.scope(), original.captureId())).thenReturn(Optional.of(replacement));
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, ref(OLD_HASH), node.settings(), Map.of());
        when(f.notes.origin(token)).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, token, origin)).thenReturn(ref(OLD_HASH));
        f.publishedReplacement(node.id(), replacement);
        var sink = privateBinding(TARGET, OLD_HASH);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(sink),
                new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
            f.executions.abandon(START, CLAIM, ACTIVE);
            when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(sink), null)));
        }
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    @Test
    void anAttachedReplacementKeepsItsPinnedVersionWhileANewReaderCannotJoinIt() {
        var f = new Fixture();
        var node = preImageSource(Map.of());
        var original = retainPreFixCapture(f, node);
        var replacement = new CapturePreparation(original.scope(), CapturePreparation.Mode.SHARED_SRS,
                "srs-recovery-" + "c".repeat(64), original.captureId(), original.sourceIdentityHash(),
                UUID.randomUUID().toString(), CHAIN, UUID.randomUUID().toString());
        when(f.capture.read(original.scope(), original.captureId())).thenReturn(Optional.of(replacement));
        var owner = PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN);
        var token = new RequiredNoteScope(owner, 1);
        var old = new ConnectorRef(List.of(), "unused", "1.0", null, preImageRef().spec(), OLD_HASH, false);
        var origin = ConnectorNoteOrigin.capturePipeline(CONNECTOR, old, node.settings(), Map.of());
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(origin));
        when(f.notes.origin(token)).thenReturn(origin);
        when(f.connectors.resolveRetained(f.notes, token, origin)).thenReturn(old);
        prepareEmptySelection(f);
        assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        f.publishedReplacement(node.id(), replacement);
        f.executions.prepare(START, List.of(node), CLAIM, ACTIVE);
        verify(f.bindings).prepare(START, List.of());
        verify(f.notes, never()).open(PipelineConnectorExecutions.chainOwner(SCOPE, replacement.chainId()));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"key", "direct", "usage", "key-usage", "settings-usage", "connector-usage",
            "narrow", "canonical-narrow", "direct-narrow", "expand", "canonical-usage", "versioned-usage"})
    void aReplacementWithoutACaptureBindingStillOwnsThePublishedReader(String edit) {
        boolean narrow = edit.endsWith("narrow");
        boolean changeKey = edit.startsWith("key");
        boolean editedSettings = edit.equals("settings-usage") || edit.equals("connector-usage");
        var f = new Fixture();
        var settings = Map.<String, Object>of("preImage", true);
        var resource = new SourceResource("input", null, edit.equals("connector-usage") ? "other" : CONNECTOR, settings, SourceMode.CDC,
                List.of(TableRef.literal("orders")), new Srs(changeKey ? "edited" : null, "3d", null, null, true), null);
        boolean shared = changeKey || editedSettings || edit.equals("narrow") || edit.equals("canonical-narrow") || edit.equals("expand");
        var reference = new SourceRef.Spec("input", shared,
                edit.equals("settings-usage") ? Map.of("preImage", false) : settings);
        var pipeline = new PipelineResource("flow", null, List.of(reference), null, null, null, null, null);
        var resolution = SourceCaptureResolution.forSelectedTables(pipeline, reference, resource, List.of("orders")).orElseThrow();
        var node = StoreBackedDagSource.captureConnectorNode(pipeline, reference, resource, resolution, false);
        var chain = SourceCaptureIdentity.pipelineShared(CONNECTOR, settings, null, Map.of());
        if (edit.equals("versioned-usage"))
            chain = SourceCaptureIdentity.versionedSharedChain(chain, OLD_HASH, PipelineConnectorExecutions.discriminator(SCOPE, 1));
        var capture = SourceCaptureIdentity.sharedCapture(chain);
        var business = PipelineConnectorExecutions.business(SCOPE);
        var identity = SourceCaptureIdentity.physical(CONNECTOR, settings);
        var previous = edit.equals("canonical-narrow") || edit.equals("canonical-usage") || edit.equals("versioned-usage")
                ? new CapturePreparation(business, CapturePreparation.Mode.SHARED_SRS, chain, capture, identity, UUID.randomUUID().toString())
                : new CapturePreparation(business, CapturePreparation.Mode.SHARED_SRS,
                        "srs-recovery-" + "c".repeat(64), capture, identity,
                        UUID.randomUUID().toString(), chain, UUID.randomUUID().toString());
        when(f.capture.read(previous.scope(), capture)).thenReturn(Optional.of(previous));
        f.publishedReplacement(node.id(), previous);
        var notes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
        var old = new ConnectorRef(List.of(), "unused", "1.0", null, preImageRef().spec(), OLD_HASH, false);
        var original = ConnectorNoteOrigin.capturePipeline(CONNECTOR, old, settings, Map.of());
        when(f.notes.origin(notes)).thenReturn(original);
        when(f.connectors.resolveRetained(f.notes, notes, original)).thenReturn(old);
        when(f.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        when(f.connectors.resolve(CONNECTOR, OLD_HASH)).thenReturn(old);
        when(f.connectors.resolve(CONNECTOR, NEW_HASH)).thenReturn(preImageRef());
        when(f.notes.prepareOrigin(any(), any())).thenAnswer(call -> call.getArgument(1));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, List.of(privateBinding(TARGET, OLD_HASH)),
                new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        prepareEmptySelection(f);
        if (edit.endsWith("usage")) {
            when(f.notes.originIfPresent(notes)).thenReturn(Optional.of(original));
            if (editedSettings) {
                assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                        .isInstanceOfSatisfying(TapstateException.class, error ->
                                assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
                verify(f.bindings, never()).prepare(any(), any());
                verify(f.consumers, never()).detach(any(), anyLong(), any());
            }
            if (!previous.replacement()) {
                var prepared = new Handoff(2, Phase.PREPARED, List.of(shared(node, chain, OLD_HASH)), List.of());
                var pending = state(1, List.of(privateBinding(TARGET, NEW_HASH)), prepared);
                assertThat(f.executions.replacementVersions(pending, ACTIVE)).isEmpty();
            }
            var published = state(1, List.of(privateBinding(TARGET, NEW_HASH)), null);
            when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(published));
            when(f.bindings.loadAll()).thenReturn(Map.of(pipeline.id(), published));
            var usage = new PipelineConnectorUsage(f.intents, mock(io.tapstate.spi.store.PipelineDraftStore.class),
                    ACTIVE, f.executions);
            assertThat(usage.forPipeline(pipeline.id())).anySatisfy(version -> {
                assertThat(version.nodeId()).isEqualTo("input");
                assertThat(version.connectorId()).isEqualTo(CONNECTOR);
                assertThat(version.chainId()).isEqualTo(previous.chainId());
                assertThat(version.sha256()).isEqualTo(OLD_HASH);
            });
            assertThat(usage.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isOne();
            var key = new SrsConsumerKey(previous.chainId(), SCOPE.pipelineId(), node.id());
            var detached = new SrsConsumerMembership(new SrsConsumerContext(key, SCOPE.stateGeneration()),
                    5, true, Set.of(), CLAIM);
            when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(detached));
            assertThat(usage.usages(CONNECTOR, OLD_HASH, null, 1, 10).total()).isZero();
            return;
        }
        if (narrow || edit.equals("expand")) {
            var key = new SrsConsumerKey(previous.chainId(), SCOPE.pipelineId(), node.id());
            var member = new SrsConsumerMembership(new SrsConsumerContext(key, SCOPE.stateGeneration()), 4, false,
                    narrow ? Set.of("orders", "customers") : Set.of("customers"), CLAIM);
            when(f.consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
            when(f.consumers.findMembership(key)).thenReturn(Optional.of(member));
            when(f.consumers.find(key)).thenReturn(Optional.of(member));
            if (edit.equals("direct-narrow") || edit.equals("expand")) {
                assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                        .isInstanceOfSatisfying(TapstateException.class, error ->
                                assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
                verify(f.bindings, never()).prepare(any(), any());
            } else {
                if (!previous.replacement()) {
                    var request = new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of());
                    var bound = shared(node.subscription(), chain, OLD_HASH);
                    when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(0, List.of(), request)));
                    when(f.bindings.seed(START, List.of(bound))).thenReturn(state(1, List.of(bound), request));
                }
                f.executions.prepare(START, List.of(node), CLAIM, ACTIVE);
                verify(f.bindings).prepare(START, previous.replacement() ? List.of() : List.of(shared(node.subscription(), chain, OLD_HASH)));
            }
        } else if (changeKey) {
            assertThatThrownBy(() -> f.executions.prepare(START, List.of(node), CLAIM, ACTIVE))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
            verify(f.bindings, never()).prepare(any(), any());
        } else {
            f.executions.prepare(START, List.of(node), CLAIM, ACTIVE);
            verify(f.bindings).prepare(START, List.of(privateBinding(node, OLD_HASH)));
        }
        verify(f.consumers, never()).detach(any(), anyLong(), any());
    }

    private static ConnectorRef preImageRef() {
        return new ConnectorRef(List.of(), "unused", "2.0.11", null,
                "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", NEW_HASH, false);
    }

    private static CapturePreparation retainPreFixCapture(Fixture f, PipelineConnectorExecutions.Node source) {
        var scope = PipelineConnectorExecutions.business(SCOPE);
        var preparation = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS, CHAIN,
                SourceCaptureIdentity.sharedCapture(CHAIN), SourceCaptureIdentity.physical(CONNECTOR, source.settings()),
                UUID.randomUUID().toString());
        when(f.capture.read(scope, preparation.captureId())).thenReturn(Optional.of(preparation));
        when(f.connectors.resolve(CONNECTOR)).thenReturn(preImageRef());
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, CHAIN), 1);
        when(f.notes.originIfPresent(token)).thenReturn(Optional.of(new io.tapstate.spi.store.RequiredNoteOrigin(CONNECTOR, OLD_HASH, """
                ["pipeline-source-settings-v2",["map",{"database":["string","orders"],"preImage":["boolean",true]}],\
                ["map",{}],["map",{"database":["string","orders"]}],["map",{}]]
                """.getBytes(java.nio.charset.StandardCharsets.UTF_8))));
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(
                state(0, List.of(), new Handoff(START.intentRevision(), Phase.REQUESTED, List.of(), List.of()))));
        return preparation;
    }

    private static void prepareEmptySelection(Fixture f) {
        when(f.bindings.prepare(eq(START), any())).thenAnswer(call -> state(0, List.of(),
                new Handoff(START.intentRevision(), Phase.PREPARED, call.getArgument(1), List.of())));
    }

    @Test
    void restartingWithTheSameHashKeepsItsExistingPrivateNoteOwner() {
        var f = new Fixture();
        var oldBinding = privateBinding(TARGET, NEW_HASH);
        var current = List.of(oldBinding);
        var origin = origin(TARGET, NEW_HASH);
        when(f.bindings.load(SCOPE)).thenReturn(Optional.of(state(1, current,
                new Handoff(2, Phase.REQUESTED, List.of(), List.of()))));
        when(f.bindings.prepare(START, current)).thenReturn(state(1, current,
                new Handoff(2, Phase.PREPARED, current, List.of())));
        when(f.notes.prepareOrigin(oldBinding.notes(), origin)).thenReturn(origin);

        f.executions.prepare(START, List.of(TARGET), CLAIM, ACTIVE);

        verify(f.bindings).prepare(START, current);
        verify(f.connectors).markBound(f.notes, oldBinding.notes(), origin);
        verify(f.notes, never()).prepareArtifactBinding(any(), any(), any());
    }

    private static final class Fixture {
        final PipelineIntentStore intents = mock(PipelineIntentStore.class);
        final ConnectorBindingStore bindings = mock(ConnectorBindingStore.class);
        final CaptureStatePreparations capture = mock(CaptureStatePreparations.class);
        final RequiredNoteStore notes = mock(RequiredNoteStore.class);
        final LocalConnectorArtifacts connectors = mock(LocalConnectorArtifacts.class);
        final SrsConsumerStore consumers = mock(SrsConsumerStore.class);
        final io.tapstate.spi.store.SrsChainStore chains = mock(io.tapstate.spi.store.SrsChainStore.class);
        final SrsStoreViews srs = mock(SrsStoreViews.class);
        final PipelineConnectorExecutions executions;
        Set<String> directSources = Set.of();
        io.tapstate.spi.store.SourceBindingIdentity sourceIdentity;

        Fixture() {
            this(Duration.ofSeconds(30));
        }

        Fixture(Duration captureWait) {
            this(captureWait, false);
        }

        Fixture(Duration captureWait, boolean recovered) {
            when(intents.guardedBy(ACTIVE)).thenReturn(intents);
            when(intents.connectorBindings()).thenReturn(bindings);
            when(intents.executionBindings(SCOPE)).thenCallRealMethod();
            when(notes.guardedBy(ACTIVE)).thenReturn(notes);
            when(notes.open(any())).thenAnswer(call -> new RequiredNoteScope(call.getArgument(0), 1));
            when(connectors.withArtifactRetention(any())).thenCallRealMethod();
            when(connectors.resolve(CONNECTOR)).thenReturn(ref(NEW_HASH));
            when(connectors.artifactVersion(CONNECTOR, NEW_HASH)).thenReturn(Optional.of("2.0"));
            when(connectors.artifactVersion(CONNECTOR, OLD_HASH)).thenReturn(Optional.of("1.0"));
            when(capture.guardedBy(ACTIVE)).thenReturn(capture);
            var stores = mock(SrsStores.class);
            when(stores.consumers()).thenReturn(consumers);
            when(stores.chains()).thenReturn(chains);
            when(srs.srs(PipelineConnectorExecutions.business(SCOPE), ACTIVE)).thenReturn(stores);
            executions = new PipelineConnectorExecutions(intents, capture, notes, srs, connectors, scope -> recovered,
                    captureWait, System::nanoTime, null, ignored -> Optional.ofNullable(sourceIdentity),
                    (scope, guard) -> directSources);
        }

        void publishedReplacement(String node, CapturePreparation previous) {
            var reader = member(node, previous.chainId());
            when(consumers.forPipeline(SCOPE)).thenReturn(List.of(reader));
            var chainState = mock(io.tapstate.spi.store.SrsChainState.class);
            when(chainState.captureId()).thenReturn(previous.captureId());
            when(chainState.miningChainId()).thenReturn(previous.chainId());
            when(chains.load(previous.chainId())).thenReturn(Optional.of(chainState));
        }

        SrsConsumerMembership member(String chain) {
            return member(SOURCE.id(), chain);
        }

        SrsConsumerMembership member(String node, String chain) {
            var context = new SrsConsumerContext(new SrsConsumerKey(chain, SCOPE.pipelineId(), node), SCOPE.stateGeneration());
            var membership = new SrsConsumerMembership(context, 4, false, Set.of("orders"), CLAIM);
            when(consumers.findMembership(context.key())).thenReturn(Optional.of(membership));
            when(consumers.find(context.key())).thenReturn(Optional.of(membership));
            when(consumers.detach(context, membership.revision(), CLAIM)).thenReturn(Optional.of(membership));
            return membership;
        }
    }

    private static ConnectorRunBindings state(long revision, List<Binding> effective, Handoff handoff) {
        return new ConnectorRunBindings(SCOPE, revision, effective, handoff);
    }

    private static Binding shared(PipelineConnectorExecutions.Node node, String chain, String hash) {
        return new Binding(node.id(), node.purpose(), CONNECTOR, OLD_HASH.equals(hash) ? "1.0" : "2.0", hash,
                new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1),
                SourceCaptureIdentity.sharedCapture(chain), chain,
                chain.equals(node.legacySharedChain()) ? chain : node.canonicalSharedChain());
    }

    private static Binding privateBinding(PipelineConnectorExecutions.Node node, String hash) {
        return new Binding(node.id(), node.purpose(), CONNECTOR, OLD_HASH.equals(hash) ? "1.0" : "2.0", hash,
                new RequiredNoteScope(node.privateOwner(SCOPE), 1), null, null);
    }

    private static SrsConsumerKey key(String chain) {
        return new SrsConsumerKey(chain, SCOPE.pipelineId(), SOURCE.id());
    }

    private static io.tapstate.spi.store.RequiredNoteOrigin origin(PipelineConnectorExecutions.Node node, String hash) {
        return ConnectorNoteOrigin.capture(CONNECTOR, hash, node.settings());
    }

    private static ConnectorRef ref(String hash) {
        return new ConnectorRef(List.of(), "unused", "2.0.11", null, null, hash, false);
    }

    private static PipelineIntentSnapshot intent(PipelineIntentScope scope, long revision, PipelineState targetState) {
        return new PipelineIntentSnapshot(scope, revision, new DesiredState(scope.pipelineId(), targetState, "pinned"));
    }
}
