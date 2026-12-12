namespace JobMaster.Sdk.Runners;

public enum OnBoardingResult
{
    Accepted = 1,
    MovedToMaster,
    TooEarly,
    Invalid,
    Cancelled,
    Busy
}
