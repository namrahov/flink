package az.cbar.flinklab.model;

/**
 * Message on the "users" topic (key = id). Field names must match UserEvent in flink-job.
 * Timestamps are ISO-8601 strings, e.g. 2026-12-05T12:00:00.123456Z.
 */
public record UserEvent(Long id, String fullName, String email, String phone, String createdAt, String updatedAt) {

    public static UserEvent from(User user) {
        return new UserEvent(user.getId(), user.getFullName(), user.getEmail(), user.getPhone(),
                String.valueOf(user.getCreatedAt()), String.valueOf(user.getUpdatedAt()));
    }
}
