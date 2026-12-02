package com.sayonora.dms.http.auth;

/** Two roles, deliberately no more -- {@code ADMIN} (full access) and {@code VIEWER} (read-only, an
 * optional second account). Not an extensible permission system -- if finer-grained
 * roles become a real requirement later, this is the seam to grow, not to redesign around. */
public enum Role {
    ADMIN,
    VIEWER
}
