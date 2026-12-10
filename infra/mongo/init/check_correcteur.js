const target = db.getSiblingDB("datapulse");
const testId = "acl-test-read-only";
print("MONGO_READ_COUNT=" + target.indicateurs.countDocuments({}));
try {
    target.indicateurs.insertOne({ _id: testId });
    print("MONGO_WRITE=UNEXPECTED");
    try {
        target.indicateurs.deleteOne({ _id: testId });
    } catch (_) {}
} catch (_) {
    print("MONGO_WRITE_BLOCKED=OK");
}
