package az.cbar.flink.model;

/** Message on the "users" topic, published by spring-app from the PostgreSQL "users" table. */
public record UserEvent(Long id, String fullName, String email, String phone, String createdAt, String updatedAt) {
}
