package az.cbar.flink.config;

/** "mongo" section of application.yml. */
public record MongoConfig(String uri, String database) {

    /** Hides the password of mongodb://user:password@host URIs in logs. */
    @Override
    public String toString() {
        return "MongoConfig[uri=" + uri.replaceAll("://([^:/@]+):[^@]*@", "://$1:***@") + ", database=" + database + "]";
    }
}
