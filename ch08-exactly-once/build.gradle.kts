import xyz.mon0mon.gradle.KafkaCluster

plugins {
    id("chapter.conventions")
}

chapter {
    kafkaCluster.set(KafkaCluster.SINGLE)
    examples.put("S025Book", "xyz.mon0mon.ch08.s025_use_transactions.BookUseTransactions")
    examples.put("S025Current", "xyz.mon0mon.ch08.s025_use_transactions.CurrentUseTransactions")
}

dependencies {
    implementation(project(":common"))
}

application {
    mainClass.set("xyz.mon0mon.ch08.s025_use_transactions.CurrentUseTransactions")
}
