namespace CourierSystem.Contracts;

public static class ShipmentEventTypes
{
    public const string ShipmentCreated = "ShipmentCreated";
    public const string ShipmentPickedUp = "ShipmentPickedUp";
    public const string DeliveryAttemptFailed = "DeliveryAttemptFailed";
    public const string ShipmentDelivered = "ShipmentDelivered";
    public const string ShipmentReturnedToSender = "ShipmentReturnedToSender";
}