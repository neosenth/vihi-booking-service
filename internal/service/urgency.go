package service

import (
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
)

func protoUrgencyFromStorage(value string) gigv1.GigUrgency {
	switch value {
	case models.GigUrgencyRegular:
		return gigv1.GigUrgency_GIG_URGENCY_REGULAR
	case models.GigUrgencyHighPriority:
		return gigv1.GigUrgency_GIG_URGENCY_HIGH_PRIORITY
	case models.GigUrgencyUrgent:
		return gigv1.GigUrgency_GIG_URGENCY_URGENT
	default:
		return gigv1.GigUrgency_GIG_URGENCY_UNSPECIFIED
	}
}

