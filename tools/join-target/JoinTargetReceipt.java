import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;

/** Offline only. Never load an allocation signing key in a pipeline process. */
public final class JoinTargetReceipt {
    private JoinTargetReceipt() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException(
                    "Usage: java JoinTargetReceipt.java request.json signing-key.pk8 --exclusive-and-drained|--retire-and-drained");
        }
        var request = Files.readString(Path.of(args[0]), StandardCharsets.UTF_8).strip();
        boolean allocation = request.startsWith("[\"join-exclusive-drained-v1\",") && "--exclusive-and-drained".equals(args[2]);
        boolean retirement = request.startsWith("[\"join-retire-drained-v1\",") && "--retire-and-drained".equals(args[2]);
        if (!(allocation || retirement) || !request.endsWith("]")
                || request.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Invalid Join allocation request");
        }
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(KeyFactory.getInstance("Ed25519")
                .generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(Path.of(args[1])))));
        signer.update(request.getBytes(StandardCharsets.UTF_8));
        System.out.println(Base64.getEncoder().encodeToString(signer.sign()));
    }
}
