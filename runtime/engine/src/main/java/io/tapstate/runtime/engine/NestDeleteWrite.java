package io.tapstate.runtime.engine;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;
import io.tapstate.core.event.Envelope;
import java.io.IOException;
import java.util.List;

/** Carries a root delete and the address of its already fenced receipt store. */
public final class NestDeleteWrite implements DataSerializable {
    private Envelope row;
    private String namespace;
    private String root;
    private boolean replay;
    private List<String> ownerFields;

    public NestDeleteWrite() {}

    public NestDeleteWrite(Envelope row, String namespace, String root, boolean replay, List<String> ownerFields) {
        this.row = row;
        this.namespace = namespace;
        this.root = root;
        this.replay = replay;
        this.ownerFields = List.copyOf(ownerFields);
    }

    public Envelope row() { return row; }
    String namespace() { return namespace; }
    String root() { return root; }
    boolean replay() { return replay; }
    List<String> ownerFields() { return ownerFields; }

    @Override public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(row);
        out.writeString(namespace);
        out.writeString(root);
        out.writeBoolean(replay);
        out.writeObject(ownerFields);
    }

    @Override public void readData(ObjectDataInput in) throws IOException {
        row = in.readObject();
        namespace = in.readString();
        root = in.readString();
        replay = in.readBoolean();
        ownerFields = in.readObject();
    }
}
