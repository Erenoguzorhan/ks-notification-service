const startBaseListeners = require("./base");
const userRegistrationConfirmationListeners = require("./userRegistrationConfirmation.listener");
const inviteUserNotificationListeners = require("./inviteUserNotification.listener");
const passwordResetNotificationListeners = require("./passwordResetNotification.listener");
const reminderDeliveryListeners = require("./reminderDelivery.listener");
const weeklySummaryAvailableListeners = require("./weeklySummaryAvailable.listener");
const accountDeactivationConfirmationListeners = require("./accountDeactivationConfirmation.listener");
const languagePreferenceChangedListeners = require("./languagePreferenceChanged.listener");
const rateLimitWarningListeners = require("./rateLimitWarning.listener");
const userVerificationListeners = require("./userVerification.listener");
const userResetPasswordListeners = require("./userResetPassword.listener");

const startListener = async () => {
  try {
    await startBaseListeners();
    await userRegistrationConfirmationListeners();
    await inviteUserNotificationListeners();
    await passwordResetNotificationListeners();
    await reminderDeliveryListeners();
    await weeklySummaryAvailableListeners();
    await accountDeactivationConfirmationListeners();
    await languagePreferenceChangedListeners();
    await rateLimitWarningListeners();
    await userVerificationListeners();
    await userResetPasswordListeners();
  } catch (error) {}
};

module.exports = startListener;
