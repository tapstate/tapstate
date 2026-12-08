package io.tapstate.control.core;

import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.WriteMode;

import java.util.List;
import java.util.Objects;

/** Stores the default on publication so restarting a previously published Pipeline keeps its behavior. */
final class NestTrackingDefaults {

    private NestTrackingDefaults() {}

    static Resource apply(Resource submitted) {
        if (!(submitted instanceof PipelineResource pipeline) || pipeline.transforms() == null) {
            return submitted;
        }
        List<Step> transforms = pipeline.transforms().stream().map(NestTrackingDefaults::applyToStep).toList();
        if (transforms.equals(pipeline.transforms())) {
            return pipeline;
        }
        return new PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(), transforms,
                pipeline.view(), pipeline.serve(), pipeline.settings(), pipeline.experimental());
    }

    private static Step applyToStep(Step step) {
        if (!(step instanceof Step.Inline inline) || !(inline.body() instanceof TransformBody.Nest nest)) {
            return step;
        }
        NestRoot root = nest.root();
        if (WriteMode.APPEND.yaml().equals(root.mode()) || root.embed() == null) {
            return step;
        }
        List<Embed> children = root.embed().stream().map(NestTrackingDefaults::applyToEmbed).toList();
        if (children.equals(root.embed())) {
            return step;
        }
        NestRoot publishedRoot = new NestRoot(root.from(), root.key(), root.mode(), root.trackKeyChanges(), children);
        TransformBody.Nest published = new TransformBody.Nest(nest.primaryKey(), nest.order(), nest.entriesInMemory(),
                nest.maxElementsPerDocument(), nest.state(), publishedRoot);
        return new Step.Inline(inline.id(), inline.from(), published, inline.execution(), inline.experimental());
    }

    private static Embed applyToEmbed(Embed embed) {
        Boolean tracking = embed.trackKeyChanges();
        if (tracking == null && (embed.as() == EmbedAs.ARRAY || embed.as() == EmbedAs.ROLLUP)) {
            tracking = true;
        }
        List<Embed> children = embed.embed() == null ? null
                : embed.embed().stream().map(NestTrackingDefaults::applyToEmbed).toList();
        if (Objects.equals(tracking, embed.trackKeyChanges()) && Objects.equals(children, embed.embed())) {
            return embed;
        }
        return new Embed(embed.from(), embed.on(), embed.as(), embed.path(), embed.key(), embed.arrayKey(),
                embed.ignoreUpdates(), tracking, children, embed.rollup(), embed.orOn());
    }
}
