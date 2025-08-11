const kafka = require("../utils/kafka.client.js");
const { getDocument } = require("../utils/elasticsearch.js");
const { notificationService } = require("../services");
const consumer = kafka.consumer({
  groupId: `ks-notification-service-passwordResetNotification-group`,
});

const passwordResetNotificationListener = async () => {
  await consumer.connect();
  await consumer.subscribe({
    topic: "authService.user.passwordResetRequested",
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        console.log(
          `Received message on ${topic}: ${message.value.toString()}`,
        );

        const notice = JSON.parse(message.value.toString());

        const mappedData = {
          types: ["email"],
          isStored: true,
          template: "passwordResetNotificationTemplate",
          metadata: {
            ...notice,
            actionDeepLink:
              "this.dataSource.resetLink ?? &#39;/reset-password&#39;",
            actionText: "&#39;Reset Password&#39;",
          },
        };

        const dataViewId = notice.id;
        const dataSource = await getDocument(
          "ks_userDashboardView",
          dataViewId,
        );

        this.dataSource = dataSource.source;
        mappedData.metadata = {
          ...mappedData.metadata,
          dataSource: dataSource.source,
        };

        const targetuser = mappedData.metadata.dataSource["id"];
        mappedData.to = targetuser;
        await notificationService.sendNotification(mappedData);
      } catch (error) {
        console.error("authService.user.passwordResetRequested ", error);
      }
    },
  });
};

module.exports = passwordResetNotificationListener;
